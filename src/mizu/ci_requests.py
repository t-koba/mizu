"""Durable CI workflow attempts at exact published commits.

Singleton request keys bind a publication, SHA, workflow and attempt even
when dispatched together. One complete per-publication reservation precedes
per-workflow markers and is removed immediately before the adapter call;
immutable terminal outcomes follow it. A marker without validated terminal
evidence is unresolved and cannot authorize a retry. Reconciliation observes
only, and legacy timeout evidence is settled in a digest-bound sidecar.
An unresolved legacy multi-workflow batch is observed through its original
batch request_id (repeated once per workflow); validated answers are then
materialized as singleton proofs digest-bound to the immutable legacy marker
(and any legacy outcome/resolution that affects interpretation). The old
marker is never rewritten and the batch stays unresolved as an aggregate.
Records live in the project's evidence tree, outside the workspace.
"""
from __future__ import annotations

import contextlib
import datetime as dt
import os
import re
import stat
import uuid
from heapq import nsmallest
from itertools import islice
from pathlib import Path

from .config import CiRequestEvidence, TOML_INTEGER_MAX
from .errors import Denied, LimitExceeded, MizuError
from .fs import canonical, digest, loads_finite, lock, mkdir, safe_read, sync_dir, write_json
from .process import ADAPTER_DIAGNOSTIC_BYTES_MAX
from .vcs import (CI_NO_DISPATCH_REASONS, MAX_CI_REQUEST_ATTEMPT,
                  MAX_CI_WORKFLOWS, validate_ci_request, validate_ci_runs)

#: Ordinary CI evidence-record read bound; markers and outcomes keep this cap.
RECORD_BYTES = 8192
#: 64 KiB covers the 8 KiB envelope, sixfold JSON escaping, and resolution wrapper.
CI_DIAGNOSTIC_RECORD_BYTES = 65536
#: The diagnostic tail plus its fixed external-untrusted label.
MAX_CI_DIAGNOSTIC_BYTES = ADAPTER_DIAGNOSTIC_BYTES_MAX + 128
UNKNOWN_REASON = "dispatch_outcome_timeout"
ATTEMPT_FILE = re.compile(r"([0-9a-f]{64})\.(?:dispatch|request|resolution)\.json\Z")
ACTIVITY = "evidence/ci-request-activity.json"
_ACTIVITY_TOKEN = re.compile(r"[0-9a-f]{32}\Z")
#: Single-key sentinel used when ``matching()`` delegates to the shared scan.
_MATCHING_KEY = object()
#: Seek indexes live in a dedicated subdirectory beside the ledger, so index
#: files cannot crowd attempt markers out of a bounded scandir window. A
#: single directory entry cannot displace attempt markers.
SEEK_DIR = "seek"
SEEK_VERSION = 1
SEEK_BYTES = CI_DIAGNOSTIC_RECORD_BYTES
#: Pending retirements live *inside* seek/, never at the ledger root: root
#: certification and strict row scans admit only attempt markers beside the
#: single seek directory, while no seek reader enumerates the directory.
SEEK_RETIRE = "retire-pending.json"
_HEX64 = re.compile(r"[0-9a-f]{64}\Z")
_HEX_SHA = re.compile(r"[0-9a-f]{40}(?:[0-9a-f]{24})?\Z")
#: Bounded display identities for one exact receipt query (Stage-5 reusable).
MAX_EXACT_REQUEST_IDS = 8
#: Digest binding a singleton proof to its immutable legacy batch source.
#: A singleton derived from an unresolved legacy multi-workflow marker must
#: carry the SHA-256 of that marker's canonical bytes, plus the digests of
#: any legacy outcome/resolution records that existed when it was cut. Every
#: singleton read validates the binding against the current source bytes; a
#: changed or deleted source refuses the proof and any retry it would allow.
BATCH_DIGEST_FIELDS = frozenset(
    {"batch_dispatch_digest", "batch_outcome_digest", "batch_resolution_digest"})
#: Superseded flat index layout; removed under the writer lock before seek use.
LEGACY_SEEK_FILE = re.compile(r"seek-[0-9a-f]{64}\.json\Z")
#: Single complete pre-dispatch reservation inside ``seek/`` (never at the
#: ledger root). One atomic file per publication names the full workflow set
#: and blocks another batch while it is incomplete. Its removal, after markers
#: and activity are ready, is the point of no return immediately before the
#: adapter; complete markers without it are reconciled, never redispatched.
RESERVE_VERSION = 1
#: Up to eight 8 KiB markers plus the journal envelope.
RESERVE_BYTES = 131072
RESERVE_SUFFIX = ".reserve.json"


def request_id(publication_id: str, sha: str, workflows: list[str], attempt: int = 1) -> str:
    """Identify an exact workflow attempt (singleton) or aggregate batch.

    This preserves legacy keys: attempt one uses the receipt/SHA/name-set hash,
    and later attempts extend it. Only a singleton key can prove retry permission.
    """
    if type(attempt) is not int or not 1 <= attempt <= MAX_CI_REQUEST_ATTEMPT:
        raise Denied("Invalid CI request attempt")
    base = digest(canonical({"publication_id": publication_id, "sha": sha,
                             "workflows": sorted(workflows)}))
    return base if attempt == 1 else digest(canonical({"request_id": base, "attempt": attempt}))


class CiRequests:
    """The project's durable CI request records."""

    def __init__(self, root: Path, policy: CiRequestEvidence | None = None):
        self.project_root = Path(root)
        self.root = self.project_root / "evidence" / "ci-requests"
        self.lock = self.project_root / "locks" / "ci-requests.lock"
        self.policy = policy if policy is not None else CiRequestEvidence()

    def _path(self, identity: str, kind: str) -> Path:
        return self.root / f"{identity}.{kind}.json"

    @staticmethod
    def _has_diagnostic_outcome(record: dict, kind: str) -> bool:
        if kind == "request":
            outcome = record
        elif kind == "resolution":
            outcome = record.get("outcome")
        else:
            outcome = None
        return (isinstance(outcome, dict) and outcome.get("outcome") == "not_dispatched"
                and "diagnostic" in outcome)

    def _read(self, identity: str, kind: str) -> dict | None:
        path = self._path(identity, kind)
        try:
            info = path.lstat()
        except FileNotFoundError:
            return None
        maximum = RECORD_BYTES
        if (kind in {"request", "resolution"} and info.st_size > RECORD_BYTES):
            maximum = CI_DIAGNOSTIC_RECORD_BYTES
        raw = safe_read(self.root, path.name, maximum)
        try:
            record = loads_finite(raw)
        except (ValueError, UnicodeError, RecursionError) as exc:
            raise Denied(f"Invalid CI request record: {identity}") from exc
        if not isinstance(record, dict):
            raise Denied(f"Invalid CI request record: {identity}")
        if len(raw) > RECORD_BYTES and not self._has_diagnostic_outcome(record, kind):
            raise LimitExceeded(f"CI {kind} record exceeds {RECORD_BYTES} bytes")
        return record

    def _legacy_binding_valid(self, marker: dict) -> bool:
        """Check a singleton's digest binding against its immutable batch source.

        A marker without ``batch_id`` needs no binding. A marker with
        ``batch_id`` but no digest fields is a modern grouped singleton: it
        is valid only when no legacy multi-workflow marker exists for that
        batch (otherwise it is an unbound legacy copy). A marker with digest
        fields is a legacy-derived singleton: its ``batch_dispatch_digest``
        must equal the canonical digest of the current legacy dispatch bytes,
        and any stored outcome/resolution digests must still match. A changed
        or deleted source fails the binding, refusing the proof and any retry.
        """
        batch_id = marker.get("batch_id")
        if batch_id is None:
            return True
        if not isinstance(batch_id, str) or not _HEX64.fullmatch(batch_id):
            return False
        try:
            legacy = self._read(batch_id, "dispatch")
        except (Denied, LimitExceeded, OSError, ValueError, TypeError):
            return False
        has_digests = any(field in marker for field in BATCH_DIGEST_FIELDS)
        if legacy is None:
            return not has_digests
        if (not isinstance(legacy, dict) or legacy.get("request_id") != batch_id
                or not isinstance(legacy.get("workflows"), list)
                or len(legacy["workflows"]) <= 1):
            return not has_digests
        try:
            expected_dispatch = digest(canonical(legacy))
        except (ValueError, TypeError):
            return False
        if marker.get("batch_dispatch_digest") != expected_dispatch:
            return False
        if "batch_outcome_digest" in marker:
            try:
                current_outcome = self._read(batch_id, "request")
            except (Denied, LimitExceeded, OSError, ValueError, TypeError):
                return False
            if current_outcome is None:
                return False
            try:
                if marker["batch_outcome_digest"] != digest(canonical(current_outcome)):
                    return False
            except (ValueError, TypeError):
                return False
        if "batch_resolution_digest" in marker:
            try:
                current_resolution = self._read(batch_id, "resolution")
            except (Denied, LimitExceeded, OSError, ValueError, TypeError):
                return False
            if current_resolution is None:
                return False
            try:
                if marker["batch_resolution_digest"] != digest(canonical(current_resolution)):
                    return False
            except (ValueError, TypeError):
                return False
        return True

    def outcome(self, identity: str) -> dict | None:
        """Validated effective result; legacy timeout-unknown remains unresolved."""
        marker = self.dispatched(identity)
        return self._outcome_for_marker(identity, marker)

    def _outcome_for_marker(self, identity: str, marker: dict | None) -> dict | None:
        """Validate an outcome against a dispatch marker already read."""
        if marker is not None and _unresolved_summary(marker, identity) is None:
            raise Denied("Invalid CI dispatch marker")
        if marker is not None and not self._legacy_binding_valid(marker):
            raise Denied("Invalid or unbound CI request outcome")
        record = self._read(identity, "request")
        resolution = self._read(identity, "resolution")
        if record is None:
            if resolution is not None:
                raise Denied("Unbound CI request resolution")
            return None
        if marker is None or _validated_outcome(record, identity, marker) is None:
            raise Denied("Invalid or unbound CI request outcome")
        if record.get("outcome") != "unknown":
            if resolution is not None:
                raise Denied("Unexpected CI request resolution")
            return record
        if resolution is None:
            return None
        if (set(resolution) != {"dispatch_digest", "legacy_outcome_digest", "outcome"}
                or resolution["dispatch_digest"] != digest(canonical(marker))
                or resolution["legacy_outcome_digest"] != digest(canonical(record))
                or not isinstance(resolution["outcome"], dict)):
            raise Denied("Invalid or unbound CI request resolution")
        effective = resolution["outcome"]
        if (effective.get("outcome") == "unknown"
                or _validated_outcome(effective, identity, marker) is None):
            raise Denied("Invalid CI request resolution outcome")
        return effective

    def prior_spend_possible(self, publication_id: str, sha: str,
                             workflow: str, attempt: int) -> bool:
        """Conservative risk at dispatch time, not permission to retry.

        Only validated no-spend outcomes for *every* earlier exact attempt
        establish no prior spend. Ignore their historical risk flags: a later
        exact reconciliation can now prove that the whole chain spent nothing.
        Missing, unreadable or over-budget history cannot prove that. Read at
        most policy.record_limit attempts, without scanning unrelated evidence.
        """
        if attempt - 1 > self.policy.record_limit:
            return True
        for prior in range(1, attempt):
            identity = request_id(publication_id, sha, [workflow], prior)
            try:
                outcome = self.outcome(identity)
            except (Denied, LimitExceeded, OSError, ValueError, TypeError):
                return True
            if outcome is None or outcome.get("outcome") != "not_dispatched":
                return True
        return False

    def require_all_prior_not_dispatched(self, publication_id: str, sha: str,
                                         workflow: str, attempt: int) -> None:
        """Authorize a numbered retry only when every earlier attempt proves no spend.

        Each preceding exact singleton attempt must have a validated
        ``not_dispatched`` outcome. Any run, unknown, missing, corrupt,
        unreadable or over-budget history refuses spend; the risk flag
        recorded at dispatch time never authorizes it. A legacy singleton
        timeout-unknown settled through its validated sidecar counts as its
        effective outcome. Read at most ``policy.record_limit`` attempts.
        """
        if type(attempt) is not int or not 2 <= attempt <= MAX_CI_REQUEST_ATTEMPT:
            raise Denied("Invalid CI request attempt")
        if attempt - 1 > self.policy.record_limit:
            raise Denied(
                f"CI workflow {workflow!r} requires its preceding attempt's "
                "durable no-dispatch outcome")
        for prior in range(1, attempt):
            identity = request_id(publication_id, sha, [workflow], prior)
            try:
                outcome = self.outcome(identity)
            except (Denied, LimitExceeded, OSError, ValueError, TypeError) as exc:
                raise Denied(
                    f"CI workflow {workflow!r} requires its preceding attempt's "
                    "durable no-dispatch outcome") from exc
            if outcome is None or outcome.get("outcome") != "not_dispatched":
                raise Denied(
                    f"CI workflow {workflow!r} requires its preceding attempt's "
                    "durable no-dispatch outcome")

    def resolve(self, identity: str, record: dict) -> None:
        """Retain a provider answer without replacing legacy timeout evidence."""
        if self.outcome(identity) is not None:
            raise Denied("CI request is already resolved")
        marker = self.dispatched(identity)
        if (marker is None or record.get("outcome") == "unknown"
                or _validated_outcome(record, identity, marker) is None):
            raise Denied("Invalid CI request resolution outcome")
        legacy = self._read(identity, "request")
        if legacy is None:
            self.record_outcome(identity, record)
        else:
            self._write(identity, "resolution", {
                "dispatch_digest": digest(canonical(marker)),
                "legacy_outcome_digest": digest(canonical(legacy)), "outcome": record})

    def dispatched(self, identity: str) -> dict | None:
        """The marker written before the adapter call, if an attempt began.

        Singleton markers bound to a legacy batch validate their digest
        binding on every read; a changed or deleted legacy source refuses
        the marker.
        """
        marker = self._read(identity, "dispatch")
        if marker is not None and not self._legacy_binding_valid(marker):
            raise Denied("Invalid or unbound CI dispatch marker")
        return marker

    def mark_dispatch(self, identity: str, record: dict) -> None:
        """Write the point of no return before the provider is called.

        A publication certified free of legacy markers gets a bounded seek
        index, updated in the same lock generation as its dispatch marker.
        """
        self._write(identity, "dispatch", record, before=self._seek_update)

    def _reserve_path(self, publication_id: str) -> Path:
        return self.root / SEEK_DIR / f"{publication_id}{RESERVE_SUFFIX}"

    def _reserve_read(self, publication_id: str) -> tuple[dict | None, bool]:
        """The publication's complete pre-dispatch reservation, if any.

        The single per-publication file exists only until the complete marker
        set and its activity facts are ready. Its presence is a recoverable
        pre-dispatch intent; its atomic removal is the point of no return.
        Malformed or unreadable intent never authorizes spend.
        """
        if not isinstance(publication_id, str) or not _HEX64.fullmatch(publication_id):
            return None, True
        path = self._reserve_path(publication_id)
        try:
            path.lstat()
        except FileNotFoundError:
            return None, False
        except OSError:
            return None, True
        try:
            raw = safe_read(
                self.root, f"{SEEK_DIR}/{publication_id}{RESERVE_SUFFIX}", RESERVE_BYTES)
        except (Denied, LimitExceeded, OSError, ValueError, TypeError):
            return None, True
        try:
            record = loads_finite(raw)
        except (ValueError, UnicodeError, RecursionError):
            return None, True
        if (not isinstance(record, dict)
                or set(record) != {"version", "batch", "publication_id", "sha",
                                   "attempt", "markers"}
                or type(record.get("version")) is not int
                or record["version"] != RESERVE_VERSION
                or record.get("publication_id") != publication_id
                or not isinstance(record.get("batch"), str)
                or not _HEX64.fullmatch(record["batch"])
                or type(record.get("attempt")) is not int
                or not 1 <= record["attempt"] <= MAX_CI_REQUEST_ATTEMPT
                or not isinstance(record.get("markers"), list)
                or not 1 <= len(record["markers"]) <= MAX_CI_WORKFLOWS):
            return None, True
        try:
            if len(canonical(record)) > RESERVE_BYTES:
                return None, True
        except (ValueError, TypeError):
            return None, True
        sha, attempt = record["sha"], record["attempt"]
        markers = record["markers"]
        try:
            validate_ci_request(sha, [m["workflows"][0] for m in markers
                                      if isinstance(m, dict) and isinstance(m.get("workflows"), list)])
        except (Denied, KeyError, TypeError, IndexError):
            return None, True
        seen = set()
        workflows: list[str] = []
        for marker in markers:
            if not isinstance(marker, dict):
                return None, True
            try:
                if len(canonical(marker)) > RECORD_BYTES:
                    return None, True
            except (ValueError, TypeError):
                return None, True
            if _unresolved_summary(marker, marker.get("request_id")) is None:
                return None, True
            if (len(marker.get("workflows", [])) != 1
                    or (marker.get("publication_id"), marker.get("sha"),
                        marker.get("attempt")) != (publication_id, sha, attempt)):
                return None, True
            identity = marker["request_id"]
            if identity in seen:
                return None, True
            seen.add(identity)
            workflow = marker["workflows"][0]
            workflows.append(workflow)
            if request_id(publication_id, sha, [workflow], attempt) != identity:
                return None, True
            if len(markers) > 1:
                if marker.get("batch_id") != record["batch"]:
                    return None, True
            elif marker.get("batch_id", record["batch"]) != record["batch"]:
                return None, True
            for field in BATCH_DIGEST_FIELDS:
                value = marker.get(field)
                if value is not None and (not isinstance(value, str) or not _HEX64.fullmatch(value)):
                    return None, True
            if any(field in marker for field in BATCH_DIGEST_FIELDS) and "batch_id" not in marker:
                return None, True
        try:
            if request_id(publication_id, sha, sorted(workflows), attempt) != record["batch"]:
                return None, True
        except Denied:
            return None, True
        if len(set(workflows)) != len(workflows):
            return None, True
        return record, False

    def _reserve_commit_locked(self, publication_id: str, batch: str) -> None:
        """Remove a validated pre-dispatch intent; caller holds the ledger lock."""
        record, invalid = self._reserve_read(publication_id)
        if invalid or record is None or record["batch"] != batch:
            raise Denied("Invalid CI request reservation journal")
        try:
            self._reserve_path(publication_id).unlink()
        except OSError as exc:
            raise Denied("Cannot commit CI workflow reservation") from exc
        # The provider call is not reached unless this transition is durable
        # wherever directory synchronization is supported.
        sync_dir(self._reserve_path(publication_id).parent)

    @staticmethod
    def _markers_match_ignoring_time(left: dict, right: dict) -> bool:
        return ({k: v for k, v in left.items() if k != "dispatched_at"}
                == {k: v for k, v in right.items() if k != "dispatched_at"})

    def recover_uncommitted(self, batch: str, template: list[dict],
                            before_commit=None) -> list[dict]:
        """Complete a pre-adapter reservation and cross its commit boundary.

        The complete per-publication intent proves the adapter was never
        invoked. Exact replay may finish missing markers and index entries;
        mismatched outcomes, markers, or corrupt intent refuse spend. The
        caller's bounded activity callback runs while the intent still blocks
        overlapping batches. Removing the intent is the durable point of no
        return immediately before the provider call.
        """
        if not isinstance(template, list) or not template:
            raise Denied("Invalid CI dispatch marker")
        first = template[0]
        publication, sha, attempt = first.get("publication_id"), first.get("sha"), first.get("attempt")
        for marker in template:
            if len(canonical(marker)) > RECORD_BYTES:
                raise LimitExceeded(f"CI dispatch record exceeds {RECORD_BYTES} bytes")
            if (_unresolved_summary(marker, marker.get("request_id")) is None
                    or len(marker.get("workflows", [])) != 1
                    or (marker.get("publication_id"), marker.get("sha"),
                        marker.get("attempt")) != (publication, sha, attempt)):
                raise Denied("Invalid CI dispatch marker")
        names = [marker["workflows"][0] for marker in template]
        validate_ci_request(sha, names)
        try:
            expected_batch = request_id(publication, sha, sorted(names), attempt)
        except Denied as exc:
            raise Denied("Invalid CI dispatch marker") from exc
        if expected_batch != batch:
            raise Denied("Invalid CI dispatch marker")
        if len(template) > 1:
            for marker in template:
                if marker.get("batch_id") != batch:
                    raise Denied("Invalid CI dispatch marker")
        elif template[0].get("batch_id", batch) != batch:
            raise Denied("Invalid CI dispatch marker")
        with lock(self.lock):
            journal, invalid = self._reserve_read(publication)
            if invalid or journal is None:
                raise Denied("A CI workflow attempt is already recorded; replay it separately")
            if journal.get("batch") != batch:
                raise Denied("A different CI workflow reservation is still pending")
            if (journal.get("sha"), journal.get("attempt")) != (sha, attempt):
                raise Denied("Replay recorded CI workflow attempts separately from other workflows")
            stored = journal["markers"]
            if len(stored) != len(template):
                raise Denied("Replay recorded CI workflow attempts separately from other workflows")
            by_id = {m["request_id"]: m for m in stored}
            for marker in template:
                identity = marker["request_id"]
                expected = by_id.get(identity)
                if expected is None or not self._markers_match_ignoring_time(expected, marker):
                    raise Denied("Replay recorded CI workflow attempts separately from other workflows")
            for marker in stored:
                identity = marker["request_id"]
                try:
                    if self._read(identity, "request") is not None:
                        raise Denied("A CI workflow attempt is already recorded; replay it separately")
                    if self._read(identity, "resolution") is not None:
                        raise Denied("A CI workflow attempt is already recorded; replay it separately")
                except (Denied, LimitExceeded, OSError, ValueError, TypeError) as exc:
                    raise Denied("A CI workflow attempt is already recorded; replay it separately") from exc
                try:
                    existing = self._read(identity, "dispatch")
                except (Denied, LimitExceeded, OSError, ValueError, TypeError) as exc:
                    raise Denied("Invalid CI request reservation journal") from exc
                if existing is not None and canonical(existing) != canonical(marker):
                    raise Denied("Replay recorded CI workflow attempts separately from other workflows")
            entries, invalid_index = self._seek_read(publication)
            if invalid_index:
                raise Denied("Invalid CI request seek index")
            mkdir(self.root)
            write_json(self.project_root / ACTIVITY, uuid.uuid4().hex)
            for marker in stored:
                identity = marker["request_id"]
                existing = self._read(identity, "dispatch")
                if existing is None:
                    self._seek_update(identity, marker)
                    write_json(self._path(identity, "dispatch"), marker, exclusive=True)
                else:
                    self._seek_update(identity, marker)
            if before_commit is not None:
                before_commit(list(stored))
            self._reserve_commit_locked(publication, batch)
            return list(stored)

    def mark_workflows(self, markers: list[dict], before_commit=None) -> None:
        """Reserve every workflow before invoking the adapter.

        One complete per-publication intent blocks overlapping batches while
        per-workflow markers and the bounded seek index are written. An error
        or process crash leaves the intent for exact replay to complete. The
        caller records activity before the intent is removed; that durable
        removal is the point of no return immediately before provider call.
        """
        first = markers[0]
        publication, sha, attempt = first["publication_id"], first["sha"], first["attempt"]
        for marker in markers:
            if len(canonical(marker)) > RECORD_BYTES:
                raise LimitExceeded(f"CI dispatch record exceeds {RECORD_BYTES} bytes")
            if (_unresolved_summary(marker, marker["request_id"]) is None
                    or len(marker["workflows"]) != 1
                    or (marker["publication_id"], marker["sha"], marker["attempt"]) != (publication, sha, attempt)):
                raise Denied("Invalid CI dispatch marker")
        names = [marker["workflows"][0] for marker in markers]
        validate_ci_request(sha, names)
        workflows = set(names)
        try:
            batch = request_id(publication, sha, sorted(names), attempt)
        except Denied as exc:
            raise Denied("Invalid CI dispatch marker") from exc
        if len(markers) > 1:
            for marker in markers:
                if marker.get("batch_id") != batch:
                    raise Denied("Invalid CI dispatch marker")
        elif markers[0].get("batch_id", batch) != batch:
            raise Denied("Invalid CI dispatch marker")
        with lock(self.lock):
            journal, invalid = self._reserve_read(publication)
            if invalid:
                raise Denied("Invalid CI request reservation journal")
            if journal is not None:
                raise Denied("An earlier CI workflow reservation is still pending")
            for marker in markers:
                identity = marker["request_id"]
                if any(self._read(identity, kind) is not None
                       for kind in ("dispatch", "request", "resolution")):
                    raise Denied("A CI workflow attempt is already recorded; replay it separately")
            entries, invalid = self._seek_read(publication)
            if invalid:
                raise Denied("Invalid CI request seek index")
            if entries is None:
                rows, stopped = self._rows(strict=True)
                if stopped:
                    raise Denied("CI request scan cannot certify dispatch safety")
                rows = [row for row in rows if row["publication_id"] == publication]
            else:
                rows = []
                for identity, date in entries:
                    marker = self.dispatched(identity)
                    row = None if marker is None else _unresolved_summary(marker, identity)
                    if row is None or row["publication_id"] != publication or row["date"] != date:
                        raise Denied("Invalid indexed CI dispatch marker")
                    rows.append(row)
            if any(row["sha"] == sha and workflows.intersection(row["workflows"])
                   and row["attempt"] >= attempt
                   for row in rows):
                raise Denied("An overlapping CI workflow attempt may already have spent a run")
            mkdir(self.root)
            write_json(self.project_root / ACTIVITY, uuid.uuid4().hex)
            mkdir(self.root / SEEK_DIR)
            intent = {"version": RESERVE_VERSION, "batch": batch,
                      "publication_id": publication, "sha": sha, "attempt": attempt,
                      "markers": list(markers)}
            if len(canonical(intent)) > RESERVE_BYTES:
                raise LimitExceeded("CI reservation journal exceeds its byte limit")
            write_json(self._reserve_path(publication), intent, exclusive=True)
            for marker in markers:
                identity = marker["request_id"]
                self._seek_update(identity, marker)
                write_json(self._path(identity, "dispatch"), marker, exclusive=True)
            if before_commit is not None:
                before_commit(list(markers))
            self._reserve_commit_locked(publication, batch)

    def migrate_legacy_batch(self, batch_id: str) -> list[str]:
        """Materialize missing singleton markers for an unresolved legacy batch.

        The immutable multi-workflow marker is never rewritten. Each workflow
        gets a singleton marker with the legacy dispatch instant, covered set
        and attempt, cryptographically bound to the legacy source via its
        canonical digest (plus any legacy outcome/resolution digests that
        existed when cut). Already migrated workflows are left untouched, so
        the call is idempotent. The whole migration holds the writer lock and
        is atomic like :meth:`mark_workflows`: a failure removes every marker
        and index entry this call created and leaves the legacy marker alone.
        Call only after the legacy answers have been validated against the
        exact legacy marker; the writer then links each new proof to the
        bytes it validated.
        """
        legacy = self._read(batch_id, "dispatch")
        if legacy is None:
            return []
        row = _unresolved_summary(legacy, batch_id)
        if row is None:
            raise Denied("Invalid CI dispatch marker")
        publication, sha, attempt = row["publication_id"], row["sha"], row["attempt"]
        workflows = list(row["workflows"])
        if len(workflows) <= 1:
            return []
        if self.outcome(batch_id) is not None:
            return []
        try:
            batch_dispatch_digest = digest(canonical(legacy))
        except (ValueError, TypeError) as exc:
            raise Denied("Invalid CI dispatch marker") from exc
        batch_binds: dict = {"batch_dispatch_digest": batch_dispatch_digest}
        try:
            legacy_outcome = self._read(batch_id, "request")
        except (Denied, LimitExceeded, OSError, ValueError, TypeError):
            legacy_outcome = None
        # A malformed legacy outcome is not a binding source; fail closed.
        if legacy_outcome is not None:
            try:
                batch_binds["batch_outcome_digest"] = digest(canonical(legacy_outcome))
            except (ValueError, TypeError) as exc:
                raise Denied("Invalid CI dispatch marker") from exc
        try:
            legacy_resolution = self._read(batch_id, "resolution")
        except (Denied, LimitExceeded, OSError, ValueError, TypeError):
            legacy_resolution = None
        if legacy_resolution is not None:
            try:
                batch_binds["batch_resolution_digest"] = digest(canonical(legacy_resolution))
            except (ValueError, TypeError) as exc:
                raise Denied("Invalid CI dispatch marker") from exc
        covered = legacy.get("covered", [])
        singletons: list[dict] = []
        for workflow in sorted(workflows):
            identity = request_id(publication, sha, [workflow], attempt)
            marker: dict = {"request_id": identity, "publication_id": publication,
                            "sha": sha, "workflows": [workflow],
                            "dispatched_at": legacy["dispatched_at"],
                            "attempt": attempt, "covered": covered,
                            "batch_id": batch_id, **batch_binds}
            if attempt > 1 and self.prior_spend_possible(publication, sha, workflow, attempt):
                marker["possibly_duplicate_spend"] = True
            if _unresolved_summary(marker, identity) is None:
                raise Denied("Invalid CI dispatch marker")
            if not self._legacy_binding_valid(marker):
                raise Denied("Invalid CI dispatch marker")
            singletons.append(marker)
        validate_ci_request(sha, sorted(workflows))
        with lock(self.lock):
            # Revalidate under the lock; another migrator may have finished first.
            # The source bytes must still match the digests the new proofs bind.
            legacy_now = self._read(batch_id, "dispatch")
            if legacy_now is None or _unresolved_summary(legacy_now, batch_id) is None:
                raise Denied("Invalid CI dispatch marker")
            try:
                if digest(canonical(legacy_now)) != batch_dispatch_digest:
                    raise Denied("Invalid CI dispatch marker")
            except (ValueError, TypeError) as exc:
                raise Denied("Invalid CI dispatch marker") from exc
            if "batch_outcome_digest" in batch_binds:
                try:
                    current_outcome = self._read(batch_id, "request")
                except (Denied, LimitExceeded, OSError, ValueError, TypeError):
                    raise Denied("Invalid CI dispatch marker")
                if current_outcome is None:
                    raise Denied("Invalid CI dispatch marker")
                try:
                    if digest(canonical(current_outcome)) != batch_binds["batch_outcome_digest"]:
                        raise Denied("Invalid CI dispatch marker")
                except (ValueError, TypeError) as exc:
                    raise Denied("Invalid CI dispatch marker") from exc
            if "batch_resolution_digest" in batch_binds:
                try:
                    current_resolution = self._read(batch_id, "resolution")
                except (Denied, LimitExceeded, OSError, ValueError, TypeError):
                    raise Denied("Invalid CI dispatch marker")
                if current_resolution is None:
                    raise Denied("Invalid CI dispatch marker")
                try:
                    if digest(canonical(current_resolution)) != batch_binds["batch_resolution_digest"]:
                        raise Denied("Invalid CI dispatch marker")
                except (ValueError, TypeError) as exc:
                    raise Denied("Invalid CI dispatch marker") from exc
            if self.outcome(batch_id) is not None:
                return []
            pending = [marker for marker in singletons
                       if all(self._read(marker["request_id"], kind) is None
                              for kind in ("dispatch", "request", "resolution"))]
            if not pending:
                return [marker["request_id"] for marker in singletons]
            seek_path = self._seek_path(publication)
            pending_path = self._seek_pending_path()
            try:
                old_seek = seek_path.read_bytes() if seek_path.is_file() else None
                seek_snapshot_ok = True
            except OSError:
                old_seek = None
                seek_snapshot_ok = False
            try:
                old_pending = pending_path.read_bytes() if pending_path.is_file() else None
                pending_snapshot_ok = True
            except OSError:
                old_pending = None
                pending_snapshot_ok = False
            mkdir(self.root)
            write_json(self.project_root / ACTIVITY, uuid.uuid4().hex)
            written: list[str] = []
            try:
                for marker in pending:
                    identity = marker["request_id"]
                    if any(self._read(identity, kind) is not None
                           for kind in ("dispatch", "request", "resolution")):
                        continue
                    self._seek_update(identity, marker)
                    write_json(self._path(identity, "dispatch"), marker, exclusive=True)
                    written.append(identity)
            except Exception:
                for identity in written:
                    try:
                        self._path(identity, "dispatch").unlink()
                    except OSError:
                        pass
                if seek_snapshot_ok:
                    try:
                        if old_seek is None:
                            try:
                                seek_path.unlink()
                            except FileNotFoundError:
                                pass
                            except OSError:
                                pass
                        else:
                            mkdir(self.root / SEEK_DIR)
                            seek_path.write_bytes(old_seek)
                    except OSError:
                        pass
                if pending_snapshot_ok:
                    try:
                        if old_pending is None:
                            try:
                                pending_path.unlink()
                            except FileNotFoundError:
                                pass
                            except OSError:
                                pass
                        else:
                            mkdir(self.root / SEEK_DIR)
                            pending_path.write_bytes(old_pending)
                    except OSError:
                        pass
                raise
            return [marker["request_id"] for marker in singletons]

    def record_outcome(self, identity: str, record: dict) -> None:
        """Write an immutable adapter outcome for a marked attempt."""
        self._write(identity, "request", record)

    def _write(self, identity: str, kind: str, record: dict, *, before=None) -> None:
        maximum = (CI_DIAGNOSTIC_RECORD_BYTES
                   if self._has_diagnostic_outcome(record, kind) else RECORD_BYTES)
        if len(canonical(record)) > maximum:
            raise LimitExceeded(f"CI {kind} record exceeds {maximum} bytes")
        with lock(self.lock):
            mkdir(self.root)
            # Revoke prior quiet observations durably before any evidence
            # change (in particular before a dispatch reaches the adapter).
            write_json(self.project_root / ACTIVITY, uuid.uuid4().hex)
            if before is not None:
                before(identity, record)
            write_json(self._path(identity, kind), record, exclusive=True)

    def _seek_path(self, publication_id: str) -> Path:
        return self.root / SEEK_DIR / f"{publication_id}.json"

    def _seek_pending_path(self) -> Path:
        return self.root / SEEK_DIR / SEEK_RETIRE

    def _seek_pending_read(self) -> tuple[list[str] | None, bool]:
        """Validated pending IDs; ``(None, True)`` means unreadable or over-bound.

        ``(None, False)`` is an absent witness. A malformed witness is never
        repaired or replaced: it cannot be trusted to name safe retirements.
        """
        # safe_read maps a missing file to Denied, so distinguish absence
        # with a stat of the exact path before the fail-closed bounded read.
        try:
            self._seek_pending_path().lstat()
        except FileNotFoundError:
            return None, False
        except OSError:
            return None, True
        try:
            raw = safe_read(self.root, f"{SEEK_DIR}/{SEEK_RETIRE}", SEEK_BYTES)
        except (Denied, LimitExceeded, OSError, ValueError, TypeError):
            return None, True
        try:
            record = loads_finite(raw)
        except (ValueError, UnicodeError, RecursionError):
            return None, True
        if (not isinstance(record, dict)
                or set(record) != {"version", "pending"}
                or type(record["version"]) is not int
                or record["version"] != SEEK_VERSION
                or not isinstance(record["pending"], list)
                or len(record["pending"]) > self.policy.record_limit
                or len(canonical(record)) > SEEK_BYTES):
            return None, True
        pending = record["pending"]
        if (any(not isinstance(value, str) or not _HEX64.fullmatch(value)
                for value in pending)
                or len(set(pending)) != len(pending)):
            return None, True
        return pending, False

    def _write_seek_pending(self, pending: list[str]) -> None:
        """Publish a complete witness, bounded before any bytes are written."""
        record = {"version": SEEK_VERSION, "pending": sorted(pending)}
        if len(canonical(record)) > SEEK_BYTES:
            return
        mkdir(self.root / SEEK_DIR)
        write_json(self._seek_pending_path(), record)

    def _seek_retire_locked(self, publication_id: str) -> None:
        """Retire one proof with ``lock(self.lock)`` already held."""
        if not isinstance(publication_id, str) or not _HEX64.fullmatch(publication_id):
            raise Denied("Invalid publication id for seek retirement")
        try:
            self._seek_path(publication_id).unlink()
            return
        except FileNotFoundError:
            return
        except OSError:
            pass
        # A transient unlink failure must not deny the caller and must not
        # lose the retirement: leave a bounded witness for the next writer.
        # A witness that cannot be validated is never overwritten.
        try:
            pending, invalid = self._seek_pending_read()
            if invalid:
                return
            ids = list(pending or ())
            if publication_id in ids or len(ids) >= self.policy.record_limit:
                return
            ids.append(publication_id)
            self._write_seek_pending(ids)
        except (MizuError, OSError, ValueError, TypeError):
            return  # Preserve the first-error availability guarantee.

    def _seek_retire(self, publication_id: str) -> None:
        """Best-effort proof retirement; a transient failure is witnessed."""
        with lock(self.lock):
            self._seek_retire_locked(publication_id)

    def retry_retire_pending(self) -> int:
        """Finish witnessed proof retirements; return the count completed.

        The common path costs one existence check and no lock or read. An
        unreadable, malformed or over-bound witness is left untouched and
        claims nothing. Only proofs actually unlinked (or already absent) are
        counted, and the witness keeps every id that still fails.
        """
        path = self._seek_pending_path()
        try:
            if not path.exists():
                return 0
        except OSError:
            return 0
        with lock(self.lock):
            pending, invalid = self._seek_pending_read()
            if invalid:
                return 0
            if not pending:
                try:
                    path.unlink()
                except (FileNotFoundError, OSError):
                    pass
                return 0
            remaining, retired = [], 0
            for publication_id in pending[:self.policy.record_limit]:
                try:
                    self._seek_path(publication_id).unlink()
                    retired += 1
                except FileNotFoundError:
                    retired += 1
                except OSError:
                    remaining.append(publication_id)
            if retired:
                if remaining:
                    self._write_seek_pending(remaining)
                else:
                    try:
                        path.unlink()
                    except (FileNotFoundError, OSError):
                        pass
            return retired

    def _seek_read(self, publication_id: str) -> tuple[list | None, bool]:
        """Validated (identity, UTC date) pairs, or (None, invalid)."""
        if not isinstance(publication_id, str) or not _HEX64.fullmatch(publication_id):
            return None, False  # No index can exist for this filter value.
        if not self._seek_path(publication_id).is_file():
            return None, False
        try:
            raw = safe_read(self.root, f"{SEEK_DIR}/{publication_id}.json", SEEK_BYTES)
        except FileNotFoundError:
            return None, False
        except (Denied, LimitExceeded, OSError, ValueError, TypeError):
            return None, True
        try:
            record = loads_finite(raw)
        except (ValueError, UnicodeError, RecursionError):
            return None, True
        if (not isinstance(record, dict)
                or set(record) != {"version", "publication_id", "entries"}
                or record["version"] != SEEK_VERSION
                or record["publication_id"] != publication_id
                or not isinstance(record["entries"], list)
                or len(record["entries"]) > self.policy.record_limit):
            return None, True
        entries = []
        for entry in record["entries"]:
            if (not isinstance(entry, dict) or set(entry) != {"request_id", "date"}
                    or not isinstance(entry["request_id"], str)
                    or not _HEX64.fullmatch(entry["request_id"])
                    or not isinstance(entry["date"], str) or len(entry["date"]) != 10):
                return None, True
            try:
                date = dt.date.fromisoformat(entry["date"])
            except ValueError:
                return None, True
            if date.isoformat() != entry["date"]:
                return None, True
            entries.append((entry["request_id"], entry["date"]))
        if (entries != sorted(entries, key=lambda pair: (pair[1], pair[0]))
                or len({identity for identity, _ in entries}) != len(entries)):
            return None, True
        return entries, False

    def _seek_certifiable(self, publication_id: str) -> bool:
        """Under the writer lock, certify that no legacy marker can hide here."""
        empty = self._seek_certifiable_many((publication_id,))
        return empty is not None and publication_id in empty

    def _seek_marker_row(self, identity: str) -> dict | None:
        """Read and validate the dispatch marker for one indexed candidate."""
        marker = loads_finite(safe_read(
            self.root, f"{identity}.dispatch.json", RECORD_BYTES))
        return _unresolved_summary(marker, identity) if isinstance(marker, dict) else None

    def _seek_certifiable_many(self, publication_ids) -> set[str] | None:
        """Certify empty indexes for candidates with no legacy markers in one pass."""
        candidates = {publication_id for publication_id in publication_ids
                      if isinstance(publication_id, str)
                      and _HEX64.fullmatch(publication_id)}
        if not candidates:
            return set()
        maximum = self.policy.name_processing_limit
        empty = set(candidates)
        try:
            with os.scandir(self.root) as entries:
                raw = list(islice(entries, maximum + 2))
            if len(raw) > maximum + 1:
                return None
            names = []
            for entry in raw:
                if entry.name == SEEK_DIR:
                    try:
                        if entry.is_dir(follow_symlinks=False):
                            continue
                    except OSError:
                        return None
                names.append(entry.name)
            if len(names) > maximum:
                return None
            for name in names:
                match = ATTEMPT_FILE.fullmatch(name)
                if match is None:
                    return None
                identity = match.group(1)
                try:
                    row = self._seek_marker_row(identity)
                except FileNotFoundError:
                    continue
                if row is None:
                    return None
                empty.discard(row["publication_id"])
                if not empty:
                    return set()
        except (OSError, Denied, LimitExceeded, ValueError, TypeError):
            return None
        return empty

    def _seek_index_entries_many(self, publication_ids) -> dict[str, list | None] | None:
        """Read every bounded dispatch marker and collect complete candidate indexes.

        The caller holds the CI writer lock, so no supported request write can
        race this scan or the create-only indexes that follow. Any unreadable,
        malformed evidence remains on the conservative shared path; an
        over-budget candidate alone is left uncertified.
        """
        candidates = {publication_id for publication_id in publication_ids
                      if isinstance(publication_id, str)
                      and _HEX64.fullmatch(publication_id)}
        if not candidates:
            return {}
        entries = {publication_id: [] for publication_id in candidates}
        seen = set()
        maximum = self.policy.name_processing_limit
        try:
            with os.scandir(self.root) as names:
                raw = list(islice(names, maximum + 2))
            if len(raw) > maximum + 1:
                return None
            names = []
            for entry in raw:
                if entry.name == SEEK_DIR:
                    try:
                        if entry.is_dir(follow_symlinks=False):
                            continue
                    except OSError:
                        return None
                names.append(entry.name)
            if len(names) > maximum:
                return None
            for name in names:
                match = ATTEMPT_FILE.fullmatch(name)
                if match is None:
                    return None
                identity = match.group(1)
                if identity in seen:
                    continue
                seen.add(identity)
                row = self._seek_marker_row(identity)
                if row is None:
                    return None
                if row["publication_id"] in candidates:
                    entries[row["publication_id"]].append((identity, row["date"]))
        except (OSError, Denied, LimitExceeded, ValueError, TypeError, RecursionError):
            return None
        certified = {}
        for publication_id, values in entries.items():
            values.sort(key=lambda pair: (pair[1], pair[0]))
            index = {"version": SEEK_VERSION, "publication_id": publication_id,
                     "entries": [{"request_id": identity, "date": date}
                                 for identity, date in values]}
            certified[publication_id] = (
                values if len(values) <= self.policy.record_limit
                and len(canonical(index)) <= SEEK_BYTES else None)
        return certified

    def _seek_update(self, identity: str, marker: dict) -> None:
        """Update one publication's index inside the dispatch lock."""
        row = None if not isinstance(marker, dict) else _unresolved_summary(marker, identity)
        publication = (row["publication_id"] if row is not None else
                       marker.get("publication_id") if isinstance(marker, dict) else None)
        entries = None
        if isinstance(publication, str) and _HEX64.fullmatch(publication):
            entries, invalid = self._seek_read(publication)
            if invalid:
                # A corrupt or over-budget index cannot be extended. Retire it
                # under this lock so readers keep using the conservative scan.
                self._seek_retire_locked(publication)
                entries, invalid = None, False
        if row is None:
            # An unindexable marker is legacy evidence for its publication.
            # Retire any index so readers fall back to the full, conservative
            # scan rather than trusting an index that cannot describe it.
            if entries is not None:
                self._seek_retire_locked(publication)
            return
        if entries is None:
            if not self._retire_legacy_seeks():
                return
            if not self._seek_certifiable(publication):
                return
            entries = []
        if any(value == identity for value, _ in entries):
            if (identity, row["date"]) not in entries:
                raise Denied("Conflicting CI request seek entry")
            return
        entries = sorted([*entries, (identity, row["date"])],
                         key=lambda pair: (pair[1], pair[0]))
        index = {"version": SEEK_VERSION, "publication_id": publication,
                 "entries": [{"request_id": value, "date": date} for value, date in entries]}
        if len(entries) > self.policy.record_limit or len(canonical(index)) > SEEK_BYTES:
            # The index cannot describe this ledger within the read budget;
            # retire it rather than leave an incomplete index behind.
            self._seek_retire_locked(publication)
            return
        mkdir(self.root / SEEK_DIR)
        write_json(self._seek_path(publication), index)

    def _establish_empty_locked(self, publication_id: str) -> bool:
        """Create an empty seek proof; the caller MUST hold ``lock(self.lock)``.

        The publication writer keeps that lock from before its receipt is
        committed through this call, so a dispatch cannot commit a marker in
        the window between receipt visibility and proof creation. Create-only
        and idempotent: a proof that already grew entries is never touched.
        """
        if not isinstance(publication_id, str) or not _HEX64.fullmatch(publication_id):
            return False
        if self._seek_path(publication_id).exists():
            return True
        mkdir(self.root / SEEK_DIR)
        write_json(self._seek_path(publication_id), {
            "version": SEEK_VERSION, "publication_id": publication_id, "entries": []},
            exclusive=True)
        return True

    def establish_empty_at_creation(self, publication_id: str) -> bool:
        """Create a durable empty seek index for a brand-new publication.

        The publication writer holds the CI writer lock from before the
        receipt is committed through this call, so a dispatch cannot commit a
        marker before the empty proof exists. A request that sees the receipt
        waits for that lock and then grows the proof rather than hiding behind
        it. Direct callers take the same lock. Emptiness needs no ledger scan
        and no global activity token here, and unrelated request writes cannot
        revoke it. Create-only and idempotent: an existing index is never
        touched, so a dispatch that has already grown it cannot lose its
        entries. A failed creation never hides the receipt; readers certify a
        missing proof and fall back to the bounded shared scan. Legacy
        publications keep that conservative lookup path.
        """
        with lock(self.lock):
            return self._establish_empty_locked(publication_id)

    def establish_publication_empty(self, publication_id: str) -> list | None:
        """Serve a publication's durable seek index, creating it if certifiable.

        Under the writer lock this returns the validated ``(request_id, date)``
        entries of an index that already exists, which may name real requests,
        or ``[]`` after writing a fresh empty index for a publication certified
        free of legacy markers naming it. It returns ``None`` when the
        publication id or existing index is invalid, or the publication-local
        certification cannot be completed. Callers treat ``None`` as uncertain
        and keep the publication on the conservative shared scan. No activity
        token is rotated here; callers suppress OSError, Denied, LimitExceeded,
        ValueError, TypeError and MizuError as before.
        """
        if not isinstance(publication_id, str) or not _HEX64.fullmatch(publication_id):
            return None
        with lock(self.lock):
            entries, invalid = self._seek_read(publication_id)
            if invalid:
                return None
            if entries is not None:
                return entries
            if not self._retire_legacy_seeks():
                return None
            if not self._seek_certifiable(publication_id):
                return None
            mkdir(self.root / SEEK_DIR)
            write_json(self._seek_path(publication_id), {
                "version": SEEK_VERSION, "publication_id": publication_id, "entries": []})
            return []

    def establish_publications(self, publication_ids) -> dict:
        """Batch positive and empty seek-index checks under one writer lock.

        Existing indexes are reused. Missing candidates receive a complete
        positive index or an empty proof only after one bounded marker scan;
        uncertain or over-budget candidates remain ``None`` for the shared
        conservative reader.
        """
        try:
            requested = tuple(dict.fromkeys(publication_ids))
        except TypeError:
            return {}
        result = {publication_id: None for publication_id in requested}
        valid = [publication_id for publication_id in requested
                 if isinstance(publication_id, str) and _HEX64.fullmatch(publication_id)]
        if not valid:
            return result
        with lock(self.lock):
            missing = []
            for publication_id in valid:
                try:
                    entries, invalid = self._seek_read(publication_id)
                except (OSError, Denied, LimitExceeded, ValueError, TypeError, MizuError):
                    continue
                if invalid:
                    continue
                if entries is not None:
                    result[publication_id] = entries
                else:
                    missing.append(publication_id)
            if not missing:
                return result
            try:
                if not self._retire_legacy_seeks():
                    return result
            except (OSError, Denied, LimitExceeded, ValueError, TypeError, MizuError):
                return result
            certified = self._seek_index_entries_many(missing)
            if certified is None:
                return result
            try:
                mkdir(self.root / SEEK_DIR)
            except (OSError, Denied, LimitExceeded, ValueError, TypeError, MizuError):
                return result
            for publication_id, entries in sorted(certified.items()):
                if entries is None:
                    continue
                index = {"version": SEEK_VERSION, "publication_id": publication_id,
                         "entries": [{"request_id": identity, "date": date}
                                     for identity, date in entries]}
                try:
                    write_json(self._seek_path(publication_id), index, exclusive=True)
                except (OSError, Denied, LimitExceeded, ValueError, TypeError, MizuError):
                    continue
                result[publication_id] = entries
        return result

    def _retire_legacy_seeks(self) -> bool:
        """Remove superseded flat index files before first seek certification."""
        maximum = self.policy.name_processing_limit
        try:
            with os.scandir(self.root) as entries:
                names = [entry.name for entry in islice(entries, maximum + 1)]
            if len(names) > maximum:
                return False
            for name in names:
                if LEGACY_SEEK_FILE.fullmatch(name):
                    (self.root / name).unlink()
            return True
        except FileNotFoundError:
            return True  # A ledger that was never created has nothing to retire.
        except (OSError, Denied, LimitExceeded, ValueError, TypeError):
            return False

    def _indexed_rows(self, publication_id: str, entries: list) -> tuple[list, bool]:
        """Revalidate each indexed candidate against its marker and outcome."""
        rows, invalid = [], False
        for identity, date in entries:
            try:
                marker = self._read(identity, "dispatch")
                row = None if marker is None else _unresolved_summary(marker, identity)
                if (row is None or row["publication_id"] != publication_id
                        or row["date"] != date):
                    invalid = True
                    continue
                outcome = self.outcome(identity)
                if outcome is not None:
                    row = _validated_outcome(outcome, identity, marker, row)
                    if (row is None or row["publication_id"] != publication_id
                            or row["date"] != date):
                        invalid = True
                        continue
                rows.append(row)
            except (Denied, LimitExceeded, OSError, ValueError, TypeError):
                invalid = True
        return rows, invalid

    def activity(self) -> str:
        """Cheap local identity, not proof the ledger was read or is quiet.

        A ledger seeded by a receipt's empty seek index has no activity token
        until the first request; like legacy records, it uses the absent-token
        generation. The directory identity still changes on every request write.
        """
        try:
            info = self.root.lstat()
        except FileNotFoundError:
            return digest(b"")
        if not stat.S_ISDIR(info.st_mode) or getattr(info, "st_file_attributes", 0) & 0x400:
            raise Denied("Invalid CI request evidence directory")
        try:
            (self.project_root / ACTIVITY).lstat()
        except FileNotFoundError:
            generation = None  # Legacy records and ledgers not yet written to.
        else:
            generation = loads_finite(safe_read(self.project_root, ACTIVITY, 64))
            if not isinstance(generation, str) or not _ACTIVITY_TOKEN.fullmatch(generation):
                raise Denied("Invalid CI request activity token")
        return digest(canonical([generation, info.st_dev, info.st_ino,
                                 info.st_mtime_ns, info.st_ctime_ns]))

    def revoke_quiet_activity(self) -> bool:
        """Rotate the durable quiet-observation token without recording a request."""
        try:
            before = self.activity()
            with lock(self.lock, blocking=False):
                mkdir(self.root)
                write_json(self.project_root / ACTIVITY, uuid.uuid4().hex)
                return self.activity() != before
        except (MizuError, OSError, ValueError, TypeError):
            return False

    def quiet_activity(self) -> str | None:
        """Certify one complete, quiescent ledger generation under the writer lock."""
        with lock(self.lock, blocking=False):
            if not self._retire_legacy_seeks():
                return None
            activity = self.activity()
            rows, incomplete = self._rows(strict=True)
            if (not incomplete and all(row["state"] in ("resolved", "not_dispatched") for row in rows)
                    and activity == self.activity()):
                return activity
        return None

    def daily(self, *, limit: int = 100) -> dict:
        """The recorded CI requests of the project, grouped by UTC day.

        Schema: ``{"days": [{"date": "YYYY-MM-DD", "requests": int,
        "covered_items": int, "items": [...]}], "total": int,
        "truncated": bool, "scan_stopped": bool}``. A day row counts the
        requests made on that UTC day and names the work items they covered,
        so the CI a unit spent is visible per day next to the requests
        themselves. A request is dated by its dispatch: the day it was made
        is the day the adapter call began, and a later answer never moves it,
        so the day comes from the marker in every state. Each item
        names the request, its workflows, the provider runs it produced and
        whether the request is ``resolved``, ``not_dispatched`` or
        ``unresolved``. Legacy timeout-unknown is unresolved until a validated
        resolution exists. Only no-spend permits a later explicit attempt.
        ``possibly_duplicate_spend`` records whether earlier exact attempts
        may have spent runs when this attempt began; later reconciliation
        never rewrites that historical flag. An unreadable result
        remains unresolved, not a reason to hide the request. The rows
        are chronological and the page holds at most ``limit`` requests.
        Bounds: at most 100 attempts per page; policy bounds retained name
        candidates and candidate-record validation (defaults 10000/1000).
        Directory names are still enumerated to select the stable lexical prefix
        and determine ``scan_stopped``; only the bounded prefix plus sentinel is
        retained.
        Trust: locally recorded evidence; an unreadable, oversized or
        invalid outcome record is never returned unvalidated and it never
        denies the valid records beside it, and a dispatch whose marker
        cannot be validated is not listed at all, because it cannot establish
        dispatch identity. Outcome identity and provider runs are checked
        against the marker and the VCS request schema. Failure: ``Denied`` on an invalid limit; a missing
        directory lists nothing.
        """
        if type(limit) is not int or not 1 <= limit <= 100:
            raise Denied("Invalid CI request listing limit")
        rows, scan_stopped = self._rows()
        page = rows[:limit]
        days = []
        for row in page:
            if days and days[-1]["date"] == row["date"]:
                day = days[-1]
            else:
                day = {"date": row["date"], "requests": 0, "covered_items": 0, "items": []}
                days.append(day)
            day["requests"] += 1
            day["covered_items"] += len(row["covered"])
            day["items"].append({key: row[key] for key in
                                 ("request_id", "publication_id", "sha", "workflows",
                                  "runs", "covered", "state", "attempt", "reason_code",
                                  "possibly_duplicate_spend")})
        return {"days": days, "total": len(rows), "truncated": len(rows) > len(page),
                "scan_stopped": scan_stopped}

    def matching_many(self, queries) -> dict:
        """Validated request identities for several publication windows in one scan.

        Schema: ``queries`` maps opaque keys to ``(publication_ids, not_before)``
        pairs; the result maps the same keys to
        ``{"items": [request_id, ...], "incomplete": bool}`` pages, newest first.
        Each page holds the identities of requests whose ``publication_id`` is
        in that query's set and whose dispatch day is on or after its UTC
        ``not_before`` date. Bounds: a publication with a validated seek index
        is read only through that index and its own markers/outcomes; only
        publications without an index share one newest-first scan of the
        validated rows that stops at the earliest window across all queries.
        The shared reader's configured name and candidate limits apply before
        date filtering, so a candidate cap reached before that window makes
        only pages naming a scanned publication incomplete instead of proving
        absence. Missing indexes in a query batch are rechecked together under
        the writer lock; one complete bounded marker pass builds positive
        indexes and certifies empty indexes for the missing candidates. The
        shared scan remains only for missing candidates whose evidence is
        uncertain or over budget. This avoids repeated full marker scans while preserving
        scan-free creation-time empty proofs. A query naming both indexed and
        legacy publications receives the indexed items plus the conservative
        legacy result.
        Trust: locally recorded evidence; a dispatch that cannot be validated
        is not an identity and is not returned. Index entries are observed under
        the writer lock and revalidated against their own markers and outcomes.
        An unestablished index falls back to the shared scan, while a malformed, stale or
        ambiguous index or candidate makes only pages naming that publication
        incomplete; a stopped shared scan makes only pages naming a scanned
        publication incomplete. Invalid dates or filters raise ``Denied``.
        """
        prepared = {}
        for key, query in queries.items():
            try:
                publication_ids, not_before = query
            except (TypeError, ValueError) as exc:
                raise Denied("Invalid CI request query") from exc
            if isinstance(not_before, dt.datetime):
                if not_before.tzinfo is None or not_before.utcoffset() is None:
                    raise Denied("Invalid CI request publication window")
                cutoff = not_before.astimezone(dt.timezone.utc).date()
            elif isinstance(not_before, dt.date):
                cutoff = not_before
            else:
                raise Denied("Invalid CI request publication window")
            try:
                wanted = frozenset(publication_ids)
            except TypeError as exc:
                raise Denied("Invalid CI request publication filter") from exc
            if any(not isinstance(value, str) or not value for value in wanted):
                raise Denied("Invalid CI request publication filter")
            prepared[key] = (wanted, cutoff.isoformat())
        if not prepared:
            return {}
        earliest = min(cutoff for _, cutoff in prepared.values())
        publications = frozenset(publication_id for wanted, _ in prepared.values()
                                  for publication_id in wanted)
        indexed, invalid_publications, legacy, missing = {}, set(), set(), set()
        for publication_id in publications:
            entries, invalid = self._seek_read(publication_id)
            if invalid:
                invalid_publications.add(publication_id)
            elif entries is not None:
                indexed[publication_id] = entries
            elif _HEX64.fullmatch(publication_id):
                missing.add(publication_id)
            else:
                legacy.add(publication_id)
        if missing:
            established = {}
            with contextlib.suppress(OSError, Denied, LimitExceeded,
                                     ValueError, TypeError, MizuError):
                established = self.establish_publications(missing)
            if not isinstance(established, dict):
                established = {}
            for publication_id in missing:
                entries = established.get(publication_id)
                if entries is None:
                    legacy.add(publication_id)
                else:
                    indexed[publication_id] = entries
        indexed_rows: list = []
        for publication_id, entries in indexed.items():
            found, invalid = self._indexed_rows(publication_id, entries)
            indexed_rows.extend(found)
            if invalid:
                invalid_publications.add(publication_id)
        shared_rows: list = []
        shared_stopped = False
        if legacy:
            dropped: list = []
            try:
                rows, stopped = self._rows(dropped=dropped)
                shared_stopped = bool(stopped or dropped)
                shared_rows = [row for row in rows if row["publication_id"] in legacy]
            except Exception:
                shared_rows = []
                shared_stopped = True
        combined = indexed_rows + shared_rows
        combined.sort(key=lambda row: (row["date"], row["request_id"]))
        return self._pages(combined, prepared, earliest, invalid_publications,
                           shared_stopped, publications, legacy)

    @staticmethod
    def _pages(rows, prepared, earliest, invalid_publications, stopped=False,
               served_publications=frozenset(), scanned_publications=None):
        items = {key: [] for key in prepared}
        for row in reversed(rows):
            if row["date"] < earliest:
                break
            for key, (wanted, cutoff) in prepared.items():
                if row["date"] >= cutoff and row["publication_id"] in wanted:
                    items[key].append(row["request_id"])

        def _incomplete(wanted) -> bool:
            if wanted & invalid_publications:
                return True
            uncertain = (served_publications if scanned_publications is None
                         else served_publications & scanned_publications)
            return bool(stopped and (wanted & uncertain))

        return {key: {"items": page,
                      "incomplete": _incomplete(prepared[key][0])}
                for key, page in items.items()}

    def matching(self, publication_ids, *, not_before: dt.date) -> dict:
        """Validated request identities for exact publication IDs, newest first.

        Schema: ``{"items": [request_id, ...], "incomplete": bool}``. Items are
        the identities of requests whose ``publication_id`` is in
        ``publication_ids`` and whose dispatch day is on or after the UTC
        ``not_before`` date. Validly indexed publications are served from
        their own seek index; publications without an index use the validated
        shared rows. Bounds: the shared reader's configured name and candidate
        limits apply before date filtering to scanned publications; if they
        end the scan before the window, only pages naming a scanned
        publication are incomplete rather than evidence of absence. A
        publication whose ledger is locally certified empty may get a durable
        empty seek index under the writer lock; a failed certification or write
        leaves the read answer on the conservative scan. No new policy is
        added, and ``daily()`` keeps its own page and order.
        Trust: locally recorded evidence; a dispatch that cannot be validated
        is not an identity and is not returned. Failure: unreadable evidence,
        an unreadable dispatch marker, or a stopped scan returns no items with
        ``incomplete`` true, because any of them could hide a match; invalid
        arguments raise ``Denied``.
        """
        return self.matching_many({_MATCHING_KEY: (publication_ids, not_before)})[_MATCHING_KEY]

    def exact_request_state(self, publication_id: str, sha: str) -> dict:
        """Bounded read-only exact-receipt CI request state (Stage-5 reusable).

        Schema: ``{"state", "request_ids", "truncated"}`` where ``state`` is
        ``not_requested`` (proven absence), ``not_dispatched`` (validated
        no-spend), ``unresolved`` (a dispatched request that may still
        produce evidence, including a validated timeout-unknown), ``resolved``
        (validated runs), or ``unknown`` (invalid, incomplete or not safely
        establishable; never ``not_requested``). ``request_ids`` holds at
        most ``MAX_EXACT_REQUEST_IDS`` validated matching identities,
        newest first; ``truncated`` marks identities omitted by this display
        count. The opening projection may also set it when row-size bounds
        require additional omission; it never asserts lookup completeness.

        Trust: locally recorded evidence only; never infers remote
        inactivity. Bounds: one bounded reservation-journal read, one bounded
        seek-retirement-journal read, one validated seek-index read and
        bounded dispatch/outcome/binding reads per indexed entry (at most
        ``policy.record_limit`` entries, configured via ``CiRequestEvidence``);
        display holds at most
        eight identities. Failure: any invalid input, missing index, invalid
        or unreadable marker/outcome/binding, stale index date, pending/invalid
        reservation journal, an invalid retirement journal, a retirement
        naming this publication, or uncertain
        entry that could hide a match returns ``unknown`` with whatever
        validated matching identities were established (possibly none).
        A pending or invalid reservation journal, or a matching pending
        retirement, never reports ``not_requested``. Mixed validated states
        report pending work first:
        ``unresolved`` takes precedence over ``resolved``, which takes
        precedence over ``not_dispatched``; any uncertainty reports
        ``unknown`` even alongside a validated ``resolved`` entry.
        Read-only: no lock, no ``daily()`` scan, no adapter/network call,
        no dispatch, no index creation or retirement, no remote inference.
        """
        unknown: dict = {"state": "unknown", "request_ids": [], "truncated": False}
        try:
            if (not isinstance(publication_id, str)
                    or _HEX64.fullmatch(publication_id) is None):
                return dict(unknown)
            if not isinstance(sha, str) or _HEX_SHA.fullmatch(sha) is None:
                return dict(unknown)
            try:
                journal, reserve_invalid = self._reserve_read(publication_id)
                retirements, retirements_invalid = self._seek_pending_read()
            except Exception:
                journal, reserve_invalid = None, True
                retirements, retirements_invalid = None, True
            journal_uncertain = bool(
                reserve_invalid or journal is not None or retirements_invalid
                or (retirements is not None and publication_id in retirements))
            entries, invalid = self._seek_read(publication_id)
        except Exception:
            return dict(unknown)
        if invalid:
            return dict(unknown)
        if entries is None:
            # No durable index: proving absence would need the unbounded
            # shared scan, so report unknown and never establish here.
            return dict(unknown)
        matching: list = []
        uncertain_matching = False
        uncertain_any = False
        for identity, date in entries:
            try:
                marker = self._read(identity, "dispatch")
            except Exception:
                uncertain_any = True
                continue
            if marker is None:
                uncertain_any = True
                continue
            try:
                marker_row = _unresolved_summary(marker, identity)
            except Exception:
                marker_row = None
            if marker_row is None:
                uncertain_any = True
                continue
            try:
                if not self._legacy_binding_valid(marker):
                    uncertain_any = True
                    continue
            except Exception:
                uncertain_any = True
                continue
            if (marker_row.get("publication_id") != publication_id
                    or marker_row.get("date") != date):
                uncertain_any = True
                continue
            if marker_row.get("sha") != sha:
                continue
            try:
                dispatched_at = dt.datetime.fromisoformat(marker["dispatched_at"])
                dispatched_at = dispatched_at.astimezone(dt.timezone.utc)
            except Exception:
                uncertain_matching = True
                uncertain_any = True
                continue
            try:
                outcome_value = self._outcome_for_marker(identity, marker)
            except Exception:
                uncertain_matching = True
                uncertain_any = True
                continue
            if outcome_value is None:
                matching.append((dispatched_at, identity, "unresolved"))
                continue
            try:
                row = _validated_outcome(outcome_value, identity, marker, marker_row)
            except Exception:
                uncertain_matching = True
                uncertain_any = True
                continue
            if (row is None or row.get("publication_id") != publication_id
                    or row.get("sha") != sha):
                uncertain_matching = True
                uncertain_any = True
                continue
            state = row.get("state")
            if state == "not_dispatched":
                matching.append((dispatched_at, identity, "not_dispatched"))
            elif state == "resolved":
                matching.append((dispatched_at, identity, "resolved"))
            elif state in ("unresolved", "unknown"):
                matching.append((dispatched_at, identity, "unresolved"))
            else:
                uncertain_matching = True
                uncertain_any = True
                continue
        matching_sorted = sorted(matching, key=lambda item: (item[0], item[1]), reverse=True)
        ids_all = [identity for _, identity, _ in matching_sorted]
        truncated = len(ids_all) > MAX_EXACT_REQUEST_IDS
        ids_shown = ids_all[:MAX_EXACT_REQUEST_IDS]
        # Conservative: any corrupt/incomplete entry, stale index date, or
        # pending/invalid reservation or retirement journal could hide a match, so
        # report unknown even when another entry is validated resolved. A
        # pending/invalid reservation never reports not_requested. A
        # validated unresolved entry is never hidden by a sibling resolved
        # entry: pending work takes precedence over completed work.
        if journal_uncertain or uncertain_matching or uncertain_any:
            return {"state": "unknown", "request_ids": ids_shown, "truncated": truncated}
        if not matching_sorted:
            return {"state": "not_requested", "request_ids": [], "truncated": False}
        states = {state for _, _, state in matching_sorted}
        if "unresolved" in states:
            overall = "unresolved"
        elif "resolved" in states:
            overall = "resolved"
        else:
            overall = "not_dispatched"
        return {"state": overall, "request_ids": ids_shown, "truncated": truncated}

    def page(self, *, limit: int = 8, offset: int = 0) -> dict:
        """Read at most eight validated attempts for the derived cost view.

        Same scan, validation and chronological order as daily(); pagination
        is positional, not a snapshot cursor. No provider calls or writes.
        """
        if (type(limit) is not int or not 1 <= limit <= 8
                or type(offset) is not int or not 0 <= offset < self.policy.record_limit):
            raise Denied("Invalid CI cost page")
        rows, stopped = self._rows()
        page = rows[offset:offset + limit]
        end = offset + len(page)
        return {"items": page, "total": len(rows), "offset": offset, "limit": limit,
                "next_offset": end if end < len(rows) else None,
                "truncated": offset > 0 or end < len(rows), "scan_stopped": stopped}

    def _rows(self, *, strict=False, dropped=None) -> tuple[list, bool]:
        """Bound name retention and validation; strict consumers cannot skip ambiguity.

        Non-strict reads enumerate the directory to choose a stable lexical
        prefix, but retain at most the configured name limit plus one sentinel.
        A caller that must fail closed can pass ``dropped``; identities of
        records whose dispatch marker cannot be read are appended to it.
        """
        maximum = self.policy.name_processing_limit
        try:
            if strict:
                with os.scandir(self.root) as entries:
                    raw = list(islice(entries, maximum + 2))
                if len(raw) > maximum + 1:
                    return [], True
                names = []
                for entry in raw:
                    if entry.name == SEEK_DIR:
                        try:
                            if entry.is_dir(follow_symlinks=False):
                                continue
                        except OSError:
                            return [], True
                    names.append(entry.name)
                if len(names) > maximum:
                    return [], True
            else:
                with os.scandir(self.root) as entries:
                    def candidates():
                        for entry in entries:
                            name = entry.name
                            if name == SEEK_DIR:
                                try:
                                    if (not entry.is_symlink()
                                            and entry.is_dir(follow_symlinks=False)):
                                        continue
                                except OSError:
                                    pass
                            yield name

                    names = nsmallest(maximum + 1, candidates())
        except FileNotFoundError:
            return [], False
        except NotADirectoryError:
            # The evidence root exists but is not a directory: this is an
            # unreadable source, not proof that no request was ever made.
            return [], True
        except OSError as exc:
            raise Denied("CI request evidence is unavailable") from exc
        rows = []
        seen = set()
        scan_stopped = len(names) > maximum
        for name in names[:maximum]:
            match = ATTEMPT_FILE.fullmatch(name)
            if match is None:
                if strict:
                    return [], True
                continue
            if match.group(1) in seen or (not strict and name.endswith(".resolution.json")):
                continue
            seen.add(match.group(1))
            if len(seen) > self.policy.record_limit:
                scan_stopped = True
                break
            identity = match.group(1)
            try:
                record = self.outcome(identity)
            except (Denied, LimitExceeded, OSError):
                # Invalid outcomes and resolutions never hide valid markers.
                record = None
            try:
                marker = self._read(identity, "dispatch")
            except (Denied, LimitExceeded, OSError):
                marker = None
            marker_row = None if marker is None else _unresolved_summary(marker, identity)
            if marker_row is None:
                if strict:
                    return [], True
                # Without a valid dispatch marker there is no evidence that a
                # CI run may have been spent, and no instant to date the
                # request by, so the request is not listed at all. A caller
                # answering an exact-head question must still know that an
                # attempt may exist here.
                if dropped is not None:
                    dropped.append(identity)
                continue
            if record is None:
                # No usable outcome: the adapter attempt began and its result
                # is unknown, so it may have spent a CI run. The marker names
                # the attempt but does not prove provider contact.
                rows.append(marker_row)
                continue
            row = _validated_outcome(record, identity, marker, marker_row)
            if row is None:
                # A readable outcome that cannot be validated is an unknown
                # outcome, not an absent request: the dispatch marker already
                # in hand proves the adapter attempt began and may have spent
                # a run, so it is listed as unresolved rather than hidden.
                rows.append(marker_row)
                continue
            rows.append(row)
        rows.sort(key=lambda row: (row["date"], row["request_id"]))
        return rows, scan_stopped


def _validated_outcome(record: dict, identity: str, marker: dict,
                        marker_row: dict | None = None) -> dict | None:
    """Validate an outcome once against the identity and its dispatch marker."""
    if marker_row is None:
        marker_row = _unresolved_summary(marker, identity)
    if (marker_row is None or record.get("covered", []) != marker.get("covered", [])
            or record.get("attempt", 1) != marker_row["attempt"]
            or record.get("batch_id") != marker.get("batch_id")
            or any(record.get(field) != marker.get(field) for field in BATCH_DIGEST_FIELDS)
            or record.get("possibly_duplicate_spend", False) != marker_row["possibly_duplicate_spend"]):
        return None
    if record.get("outcome") == "unknown":
        bound = record.get("unknown_after_seconds")
        if (type(bound) is not int or not 1 <= bound <= TOML_INTEGER_MAX
                or record.get("dispatch_digest") != digest(canonical(marker))):
            return None
        try:
            observed = dt.datetime.fromisoformat(record["requested_at"])
            dispatched = dt.datetime.fromisoformat(marker["dispatched_at"])
            if (observed - dispatched) // dt.timedelta(seconds=1) < bound:
                return None
        except (KeyError, TypeError, ValueError):
            return None
    return _summary(record, identity, marker_row)


def _summary(record: dict, identity: str, marker: dict) -> dict | None:
    """Validate a run-bound, no-spend or local unknown outcome."""
    common = {"request_id", "publication_id", "sha", "workflows", "requested_at"}
    outcome = record.get("outcome")
    not_dispatched = outcome == "not_dispatched"
    unknown = outcome == "unknown"
    fields = (common | {"attempt", "covered", "outcome", "possibly_duplicate_spend",
                      "batch_id"} | set(BATCH_DIGEST_FIELDS))
    if unknown:
        fields |= {"reason_code", "runs", "dispatch_digest", "unknown_after_seconds"}
        if record.get("reason_code") != UNKNOWN_REASON or record.get("runs") != []:
            return None
        runs = []
    elif not_dispatched:
        fields |= {"reason_code", "runs", "diagnostic"}
        if (record.get("reason_code") not in CI_NO_DISPATCH_REASONS
                or record.get("runs") != []):
            return None
        if "diagnostic" in record:
            try:
                diagnostic_bytes = len(record["diagnostic"].encode("utf-8"))
            except (AttributeError, UnicodeEncodeError):
                return None
            if (not isinstance(record["diagnostic"], str)
                    or diagnostic_bytes > MAX_CI_DIAGNOSTIC_BYTES):
                return None
        runs = []
    else:
        fields |= {"runs"}
        if outcome not in (None, "dispatched"):
            return None
        try:
            runs = validate_ci_runs(record.get("runs"), marker["sha"], marker["workflows"])
        except Denied:
            return None
    if (not common <= set(record) or set(record) - fields
            or record["request_id"] != identity
            or type(record.get("attempt", 1)) is not int
            or record.get("attempt", 1) != marker.get("attempt", 1)
            or type(record.get("possibly_duplicate_spend", False)) is not bool):
        return None
    for field in BATCH_DIGEST_FIELDS:
        value = record.get(field)
        if value is not None and (not isinstance(value, str) or not _HEX64.fullmatch(value)):
            return None
    requested = record["requested_at"]
    if not isinstance(requested, str) or len(requested) > 64:
        return None
    try:
        moment = dt.datetime.fromisoformat(requested)
    except ValueError:
        return None
    if moment.tzinfo is None:
        return None
    workflows = record["workflows"]
    if (record["publication_id"] != marker["publication_id"]
            or record["sha"] != marker["sha"]):
        return None
    try:
        validate_ci_request(record["sha"], workflows)
    except Denied:
        return None
    if sorted(workflows) != sorted(marker["workflows"]):
        return None
    covered = record.get("covered", [])
    if not isinstance(covered, list) or len(covered) > 16:
        return None
    items = []
    for entry in covered:
        if (not isinstance(entry, dict)
                or set(entry) - {"id", "rev", "kind", "publication_id", "branch",
                                 "sha", "checks"}
                or not isinstance(entry.get("id"), str) or not entry["id"]
                or type(entry.get("rev")) is not int or entry["rev"] < 1):
            return None
        items.append({"id": entry["id"], "rev": entry["rev"]})
    return {"date": marker["date"], "request_id": identity,
            "publication_id": record["publication_id"], "sha": record["sha"],
            "workflows": list(workflows), "runs": runs, "covered": items,
            "attempt": marker.get("attempt", 1),
            "state": "unknown" if unknown else "not_dispatched" if not_dispatched else "resolved",
            "possibly_duplicate_spend": marker.get("possibly_duplicate_spend", False),
            "reason_code": record.get("reason_code")}


def _unresolved_summary(record: dict, identity: str) -> dict | None:
    """One dispatch marker without an outcome, as a day row, or None."""
    fields = {"request_id", "publication_id", "sha", "workflows", "dispatched_at"}
    if (not fields <= set(record)
            or set(record) - (fields | {"covered", "attempt", "possibly_duplicate_spend",
                                        "batch_id"} | set(BATCH_DIGEST_FIELDS))):
        return None
    if record["request_id"] != identity:
        return None
    attempt = record.get("attempt", 1)
    if type(attempt) is not int or not 1 <= attempt <= MAX_CI_REQUEST_ATTEMPT:
        return None
    duplicate = record.get("possibly_duplicate_spend", False)
    if type(duplicate) is not bool or (duplicate and attempt == 1):
        return None
    dispatched = record["dispatched_at"]
    if not isinstance(dispatched, str) or len(dispatched) > 64:
        return None
    try:
        moment = dt.datetime.fromisoformat(dispatched)
    except ValueError:
        return None
    if moment.tzinfo is None:
        return None
    try:
        date = moment.astimezone(dt.timezone.utc).date().isoformat()
    except OverflowError:
        # A timezone-aware instant at the edge of the representable range can
        # parse yet have no representable UTC date; an undatable marker is
        # invalid and must not deny the valid records beside it.
        return None
    if (not isinstance(record["publication_id"], str)
            or not re.fullmatch(r"[0-9a-f]{64}", record["publication_id"])):
        return None
    workflows = record["workflows"]
    try:
        validate_ci_request(record["sha"], workflows)
        expected = request_id(record["publication_id"], record["sha"], workflows, attempt)
    except Denied:
        return None
    if expected != identity:
        return None
    if "batch_id" in record and (len(workflows) != 1
            or not isinstance(record["batch_id"], str) or not _HEX64.fullmatch(record["batch_id"])):
        return None
    for field in BATCH_DIGEST_FIELDS:
        value = record.get(field)
        if value is not None and (not isinstance(value, str) or not _HEX64.fullmatch(value)):
            return None
    if any(field in record for field in BATCH_DIGEST_FIELDS) and "batch_id" not in record:
        return None
    covered = record.get("covered", [])
    if not isinstance(covered, list) or len(covered) > 16:
        return None
    items = []
    for entry in covered:
        if (not isinstance(entry, dict)
                or set(entry) - {"id", "rev", "kind", "publication_id", "branch",
                                 "sha", "checks"}
                or not isinstance(entry.get("id"), str) or not entry["id"]
                or type(entry.get("rev")) is not int or entry["rev"] < 1):
            return None
        items.append({"id": entry["id"], "rev": entry["rev"]})
    return {"date": date,
            "request_id": identity, "publication_id": record["publication_id"],
            "sha": record["sha"], "workflows": list(workflows), "runs": [],
            "covered": items, "attempt": attempt, "state": "unresolved",
            "reason_code": None, "possibly_duplicate_spend": duplicate}
