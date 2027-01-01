"""Durable CI workflow attempts at exact published commits.

Dispatch keys bind publication, SHA, workflow, attempt and (for grouped
requests) batch. One complete per-publication reservation precedes
per-workflow markers and is removed immediately before the adapter call;
final provider outcomes follow it. The poller may seal each run once.
Each marker carries a single workflow; multi-workflow requests share one
aggregate batch id. A marker without an outcome is unresolved and cannot
authorize a retry. Reconciliation observes only. A run omits outcome;
a no-dispatch refusal is typed not_dispatched.
Records live in the project's evidence tree, outside the workspace.
Every retained receipt owns a writer-built ``seek/<publication_id>.json``
version 2 proof (empty when it has no requests); reads never create or
repair proofs and never fall back to a shared scan.
"""
from __future__ import annotations

import datetime as dt
import os
import re
import stat
import uuid
from heapq import nsmallest
from itertools import islice
from pathlib import Path

from mizu_development.driver_config import EvidenceBounds
from mizu.errors import Denied, LimitExceeded, MizuError
from mizu.fs import canonical, digest, loads_finite, lock, mkdir, safe_read, sync_dir, write_json
from mizu.process import ADAPTER_DIAGNOSTIC_BYTES_MAX
from mizu_development.vcs import check_branch
from mizu_development.vcs_responses import parse_status_runs
from mizu_development.ci_dispatch import (CI_NO_DISPATCH_REASONS, MAX_CI_REQUEST_ATTEMPT,
                                          MAX_CI_WORKFLOWS, validate_ci_request, validate_ci_runs)

#: Budget caller decisions separately from the immutable receipt pins.
MAX_COVERED_ITEMS = 16
MAX_COVERED_BYTES = 2048
PIN_BYTES = 4096
#: Seek proof format bound, independent of the configured entry limit.
SEEK_BYTES = 65536
#: A retry marker keeps its compact predecessor set and receipt-bound coverage.
RECORD_BYTES = SEEK_BYTES
# A normalized conclusion and digest binding it to the immutable outcome.
SEALED_BYTES = RECORD_BYTES + 128
#: Allow the bounded diagnostic tail (up to sixfold JSON escaping) beside a marker.
CI_DIAGNOSTIC_RECORD_BYTES = RECORD_BYTES * 2
#: The diagnostic tail plus its fixed external-untrusted label.
MAX_CI_DIAGNOSTIC_BYTES = ADAPTER_DIAGNOSTIC_BYTES_MAX + 128
ATTEMPT_FILE = re.compile(r"([0-9a-f]{64})\.(?:dispatch|request)\.json\Z")
ACTIVITY = "evidence/ci-request-activity.json"
_ACTIVITY_TOKEN = re.compile(r"[0-9a-f]{32}\Z")
#: Single-key sentinel used when ``matching()`` delegates to matching_many.
_MATCHING_KEY = object()
#: Seek indexes live in a dedicated subdirectory beside the ledger, so index
#: files cannot crowd attempt markers out of a bounded scandir window. A
#: single directory entry cannot displace attempt markers.
SEEK_DIR = "seek"
SEEK_VERSION = 2
RETIRE_VERSION = 1
#: Pending retirements live *inside* seek/, never at the ledger root: strict
#: row scans admit only attempt markers beside the
#: single seek directory, while no seek reader enumerates the directory.
SEEK_RETIRE = "retire-pending.json"
ACTIVE_INDEX_FILE = "active-index.json"
ACTIVE_INDEX_VERSION = 1
_HEX64 = re.compile(r"[0-9a-f]{64}\Z")
_HEX_SHA = re.compile(r"[0-9a-f]{40}(?:[0-9a-f]{24})?\Z")
#: Bounded display identities for one exact receipt query (Stage-5 reusable).
MAX_EXACT_REQUEST_IDS = 8
#: Single complete pre-dispatch reservation inside ``seek/`` (never at the
#: ledger root). One atomic file per publication names the full workflow set
#: and blocks another batch while it is incomplete. Its removal, after markers
#: and activity are ready, is the point of no return immediately before the
#: adapter; complete markers without it are reconciled, never redispatched.
RESERVE_VERSION = 1
#: Eight bounded markers plus the complete pre-dispatch reservation envelope.
RESERVE_BYTES = (MAX_CI_WORKFLOWS + 1) * RECORD_BYTES
RESERVE_SUFFIX = ".reserve.json"


def request_id(publication_id: str, sha: str, workflows: list[str], attempt: int = 1) -> str:
    """Identify an exact workflow attempt (singleton) or aggregate batch.

    Attempt one uses the receipt/SHA/name-set hash, and later attempts extend
    it. A singleton key names one workflow; the batch id names the sorted
    workflow set. A multi-workflow batch owns no dispatch record directly.
    """
    if type(attempt) is not int or not 1 <= attempt <= MAX_CI_REQUEST_ATTEMPT:
        raise Denied("Invalid CI request attempt")
    base = digest(canonical({"publication_id": publication_id, "sha": sha,
                             "workflows": sorted(workflows)}))
    return base if attempt == 1 else digest(canonical({"request_id": base, "attempt": attempt}))


def member_id(singleton: str, batch: str) -> str:
    """A workflow sent alone keeps its exact attempt key."""
    if singleton == batch:
        return singleton
    return digest(canonical({"batch": batch, "singleton": singleton}))


class CiRequests:
    """The project's durable CI request records."""

    def __init__(self, root: Path, policy: EvidenceBounds | None = None, *,
                 allow_unresolved_retry: bool = False):
        if type(allow_unresolved_retry) is not bool:
            raise Denied("Invalid unresolved CI retry policy")
        self.project_root = Path(root)
        self.root = self.project_root / "evidence" / "ci-requests"
        self.lock = self.project_root / "locks" / "ci-requests.lock"
        self.policy = policy if policy is not None else EvidenceBounds()
        self.allow_unresolved_retry = allow_unresolved_retry

    def _path(self, identity: str, kind: str) -> Path:
        return self.root / f"{identity}.{kind}.json"

    @staticmethod
    def _has_diagnostic_outcome(record: dict, kind: str) -> bool:
        return (kind == "request" and record.get("outcome") == "not_dispatched"
                and "diagnostic" in record)

    def _read(self, identity: str, kind: str) -> dict | None:
        path = self._path(identity, kind)
        try:
            info = path.lstat()
        except FileNotFoundError:
            return None
        maximum = RECORD_BYTES
        if kind == "request" and info.st_size > RECORD_BYTES:
            maximum = CI_DIAGNOSTIC_RECORD_BYTES
        raw = safe_read(self.root, path.name, maximum)
        try:
            record = loads_finite(raw)
        except (ValueError, UnicodeError, RecursionError) as exc:
            raise Denied(f"Invalid CI request record: {identity}") from exc
        if not isinstance(record, dict):
            raise Denied(f"Invalid CI {kind} record: {identity}")
        if (len(raw) > RECORD_BYTES and not self._has_diagnostic_outcome(record, kind)
                and not (kind == "request" and "terminal" in record and len(raw) <= SEALED_BYTES)):
            raise LimitExceeded(f"CI {kind} record exceeds {RECORD_BYTES} bytes")
        return record

    def pending_batch(self, publication: str) -> str | None:
        journal, invalid = self._reserve_read(publication)
        if invalid:
            raise Denied("Invalid CI request reservation journal")
        return journal["batch"] if journal else None

    def _reject_retired_publication(self, publication: str) -> None:
        """Do not create CI evidence after its receipt was safely retired."""
        from mizu_development.publication import Publication
        if Publication.retired_entry(self.project_root, publication) is not None:
            raise Denied("Cannot create CI evidence for a retired publication")

    def attempt_records(self, identity: str) -> tuple[dict | None, dict | None]:
        """Read a singleton marker and its final result together for replay."""
        marker = self._read(identity, "dispatch")
        record = self._read(identity, "request")
        row = _unresolved_summary(marker, identity) if marker is not None else None
        if marker is not None and row is None:
            raise Denied("Invalid CI dispatch marker")
        if record is not None and (row is None or _validated_outcome(record, marker, row) is None):
            raise Denied("Invalid or unbound CI request outcome")
        return marker, record

    def outcome(self, identity: str) -> dict | None:
        return self.attempt_records(identity)[1]

    def _retry_predecessors(self, publication_id: str, sha: str, workflow: str,
                            attempt: int, *, rows=None,
                            allow_unresolved: bool = False) -> list | None:
        """Return the exact unresolved predecessor set, or None if retry is unsafe."""
        if type(attempt) is not int or not 1 <= attempt <= MAX_CI_REQUEST_ATTEMPT:
            raise Denied("Invalid CI request attempt")
        if type(allow_unresolved) is not bool:
            raise Denied("Invalid unresolved CI retry policy")
        seen, unresolved = set(), []
        try:
            if rows is None:
                rows = self.indexed_dispatches(publication_id)
            for identity, row in rows.items():
                if (row["sha"] != sha or workflow not in row["workflows"]
                        or row["attempt"] >= attempt):
                    continue
                outcome = self.outcome(identity)
                if outcome is None:
                    if not allow_unresolved:
                        return None
                    unresolved.append([identity, row["attempt"]])
                elif outcome.get("outcome") != "not_dispatched":
                    return None
                seen.add(row["attempt"])
        except (Denied, LimitExceeded, OSError, ValueError, TypeError):
            return None
        if len(seen) != attempt - 1:
            return None
        return sorted(unresolved, key=lambda row: (row[1], row[0]))

    def prior_spend_possible(self, publication_id: str, sha: str,
                             workflow: str, attempt: int, *, rows=None,
                             allow_unresolved: bool = False) -> bool:
        """Whether earlier history is incomplete, risky, or has a known run."""
        return self._retry_predecessors(
            publication_id, sha, workflow, attempt, rows=rows,
            allow_unresolved=allow_unresolved) is None

    def require_prior_attempts_for_retry(self, publication_id: str, sha: str,
                                         workflow: str, attempt: int, *, rows=None,
                                         allow_unresolved: bool = False) -> list:
        if attempt == 1:
            raise Denied("Invalid CI request attempt")
        prior = self._retry_predecessors(
            publication_id, sha, workflow, attempt, rows=rows,
            allow_unresolved=allow_unresolved)
        if prior is None:
            if allow_unresolved:
                raise Denied(f"CI workflow {workflow!r} requires complete prior-attempt history "
                             "with no known run")
            raise Denied(f"CI workflow {workflow!r} requires its preceding attempt's "
                         "durable no-dispatch outcome")
        return prior

    def record_outcome(self, identity: str, record: dict) -> None:
        """Retain a final typed provider answer for a marked attempt."""
        marker = self._read(identity, "dispatch")
        if self._read(identity, "request") is not None:
            raise Denied("CI request is already resolved")
        row = _unresolved_summary(marker, identity) if marker else None
        if row is None or _validated_outcome(record, marker, row) is None or "terminal" in record:
            raise Denied("Invalid CI request resolution outcome")
        self._write(identity, "request", record, before=self._enroll if record["runs"] else None)

    def _active_dir(self):
        from mizu_development.work_history import _directory
        directory = self.root / SEEK_DIR / "active"
        _directory(directory.parent)
        _directory(directory)
        return directory

    def _enroll(self, identity, record):
        # Write ahead under the outcome lock. Names are retry hints only;
        # neither a hint nor its absence proves any request state.
        directory = self._active_dir()
        mkdir(directory)
        sync_dir(directory.parent)
        owner = record.get("batch_id", identity)
        write_json(directory / f"{record['publication_id']}.{owner}", None, exclusive=True)

    def _ensure_active_index(self):
        """Validate the current marker or enroll current live outcomes once."""
        with lock(self.lock):
            active_dir = self._active_dir()
            marker = self.root / SEEK_DIR / ACTIVE_INDEX_FILE
            missing = object()
            try:
                marker.lstat()
            except FileNotFoundError:
                record = missing
            else:
                try:
                    record = loads_finite(safe_read(
                        self.root, f"{SEEK_DIR}/{ACTIVE_INDEX_FILE}", 64))
                except (ValueError, UnicodeError, RecursionError) as exc:
                    raise Denied("Invalid CI active-index marker") from exc
            if record is not missing:
                if (not isinstance(record, dict) or set(record) != {"version"}
                        or type(record["version"]) is not int):
                    raise Denied("Invalid CI active-index marker")
                if record["version"] != ACTIVE_INDEX_VERSION:
                    raise Denied(
                        f"Unsupported CI active-index version {record['version']}; "
                        f"expected {ACTIVE_INDEX_VERSION}")
                return

            rows, incomplete = self._rows(strict=True)
            if incomplete:
                raise Denied("CI request inventory is incomplete for active-index initialization")
            pending = {}
            for row in rows:
                identity = row["request_id"]
                marker_record = self._read(identity, "dispatch")
                summary = _unresolved_summary(marker_record, identity) if marker_record else None
                if summary is None:
                    raise Denied("Invalid CI dispatch during active-index initialization")
                outcome_path = self._path(identity, "request")
                try:
                    outcome_path.lstat()
                except FileNotFoundError:
                    continue
                outcome = self._read(identity, "request")
                resolved = _validated_outcome(outcome, marker_record, summary)
                if resolved is None:
                    raise Denied("Invalid retained CI outcome during active-index initialization")
                if (resolved["state"] != "resolved" or not resolved["runs"]
                        or "terminal" in outcome):
                    continue
                owner = outcome.get("batch_id", identity)
                pending.setdefault((outcome["publication_id"], owner), (identity, outcome))

            if pending:
                write_json(self.project_root / ACTIVITY, uuid.uuid4().hex)
                for publication, owner in sorted(pending):
                    identity, outcome = pending[(publication, owner)]
                    path = active_dir / f"{publication}.{owner}"
                    try:
                        path.lstat()
                    except FileNotFoundError:
                        self._enroll(identity, outcome)
                    else:
                        existing = loads_finite(safe_read(
                            self.root, f"{SEEK_DIR}/active/{publication}.{owner}", 64))
                        if existing is not None:
                            raise Denied("Invalid CI active request hint")
            write_json(marker, {"version": ACTIVE_INDEX_VERSION}, exclusive=True)

    def active(self):
        self._ensure_active_index()
        try:
            entries = os.scandir(self._active_dir())
        except FileNotFoundError:
            return
        with entries:
            for entry in entries:
                publication, _, owner = entry.name.partition(".")
                if _HEX64.fullmatch(publication) and _HEX64.fullmatch(owner):
                    yield publication, owner

    def retire(self, batch):
        path = self._active_dir() / f"{batch['publication_id']}.{batch['request_id']}"
        path.unlink(missing_ok=True)
        sync_dir(path.parent)

    def observe(self, batch, data):
        """Seal exact completed members independently, never replacing a conclusion."""
        expected = {row["run_id"] for row in batch["runs"] if "conclusion" not in row}
        runs = {row["run_id"]: row for row in parse_status_runs(data, expected=expected)
                if row["sha"] == batch["sha"] and row["status"] == "completed"}
        if not runs:
            return
        with lock(self.lock):
            for member in batch["runs"]:
                run = runs.get(member["run_id"])
                if not run:
                    continue
                identity = member["member_id"]
                _, record = self.attempt_records(identity)
                if (not record or record["publication_id"] != batch["publication_id"]
                        or record.get("batch_id", identity) != batch["request_id"]
                        or record["sha"] != run["sha"] or not record["runs"]
                        or record["runs"][0]["run_id"] != run["run_id"]):
                    raise Denied("CI run differs from dispatched request")
                if "terminal" not in record:
                    conclusion = run["conclusion"]
                    record["terminal"] = {"conclusion": conclusion,
                                          "binding": digest(canonical([record, conclusion]))}
                    write_json(self._path(identity, "request"), record)
                member["conclusion"] = record["terminal"]["conclusion"]

    def dispatched(self, identity: str) -> dict | None:
        """The marker written before the adapter call, if an attempt began."""
        marker = self._read(identity, "dispatch")
        if marker is not None and _unresolved_summary(marker, identity) is None:
            raise Denied("Invalid CI dispatch marker")
        return marker

    def mark_dispatch(self, identity: str, record: dict) -> None:
        """Write the point of no return before the provider is called.

        The publication's writer-owned seek proof must already exist; a
        missing or invalid proof fails closed without spending a run. The
        proof grows in the same lock generation as its dispatch marker.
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
        try:
            batch, owner = self._validate_batch(record["markers"])
        except (Denied, LimitExceeded, ValueError, TypeError):
            return None, True
        if batch != record["batch"] or owner != (publication_id, record["sha"], record["attempt"]):
            return None, True
        return record, False

    @staticmethod
    def _validate_batch(markers) -> tuple[str, tuple[str, str, int]]:
        """Use the same singleton and owner checks for reservation, read and recovery."""
        if not isinstance(markers, list) or not markers:
            raise Denied("Invalid CI dispatch marker")
        names = []
        for marker in markers:
            if not isinstance(marker, dict):
                raise Denied("Invalid CI dispatch marker")
            identity = marker.get("request_id")
            if len(canonical(marker)) > RECORD_BYTES:
                raise LimitExceeded(f"CI dispatch record exceeds {RECORD_BYTES} bytes")
            if _unresolved_summary(marker, identity) is None:
                raise Denied("Invalid CI dispatch marker")
            binding = marker["publication_id"], marker["sha"], marker["attempt"]
            if not names:
                owner = binding
            elif binding != owner:
                raise Denied("Invalid CI dispatch marker")
            names.append(marker["workflows"][0])
        publication, sha, attempt = owner
        validate_ci_request(sha, names)
        batch = request_id(publication, sha, names, attempt)
        if any(marker.get("batch_id", marker["request_id"]) != batch for marker in markers):
            raise Denied("Invalid CI dispatch marker")
        return batch, owner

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
    def _markers_match_template(stored: dict, template: dict) -> bool:
        return ({k: v for k, v in stored.items()
                 if k not in {"dispatched_at", "retry_after_unresolved"}}
                == {k: v for k, v in template.items() if k != "dispatched_at"})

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
        expected_batch, (publication, sha, attempt) = self._validate_batch(template)
        if expected_batch != batch:
            raise Denied("Invalid CI dispatch marker")
        with lock(self.lock):
            self._reject_retired_publication(publication)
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
                if expected is None or not self._markers_match_template(expected, marker):
                    raise Denied("Replay recorded CI workflow attempts separately from other workflows")
            missing = set()
            for marker in stored:
                identity = marker["request_id"]
                if self._read(identity, "request") is not None:
                    raise Denied("A CI workflow attempt is already recorded; replay it separately")
                existing = self._read(identity, "dispatch")
                if existing is None:
                    missing.add(identity)
                elif canonical(existing) != canonical(marker):
                    raise Denied("Replay recorded CI workflow attempts separately from other workflows")
            # Only this journal can supply a missing marker for a proof entry.
            rows = self.indexed_dispatches(publication, by_id)
            # The durable reservation records an already-authorized retry;
            # recovery completes that intent rather than re-deciding its policy.
            proof, _ = self._batch_proof(publication, rows, stored, check_retry=False)
            write_json(self.project_root / ACTIVITY, uuid.uuid4().hex)
            write_json(self._seek_path(publication), proof)
            for marker in stored:
                identity = marker["request_id"]
                if identity in missing:
                    write_json(self._path(identity, "dispatch"), marker, exclusive=True)
            if before_commit is not None:
                before_commit(list(stored))
            self._reserve_commit_locked(publication, batch)
            return list(stored)

    def mark_workflows(self, markers: list[dict], before_commit=None) -> list[dict]:
        """Reserve every workflow before invoking the adapter.

        One complete per-publication intent blocks overlapping batches while
        per-workflow markers and the bounded seek index are written. Retry risk
        is captured from the same locked ledger state as admission. An error
        or process crash leaves that complete intent for exact replay; removing
        it is the point of no return immediately before provider call.
        """
        batch, (publication, sha, attempt) = self._validate_batch(markers)
        if any("retry_after_unresolved" in marker for marker in markers):
            raise Denied("Invalid CI dispatch marker")
        with lock(self.lock):
            self._reject_retired_publication(publication)
            if self.pending_batch(publication) is not None:
                raise Denied("An earlier CI workflow reservation is still pending")
            for marker in markers:
                identity = marker["request_id"]
                if any(self._read(identity, kind) is not None
                       for kind in ("dispatch", "request")):
                    raise Denied("A CI workflow attempt is already recorded; replay it separately")
            rows = self.indexed_dispatches(publication)
            proof, retry_risk = self._batch_proof(publication, rows, markers)
            reserved = self._with_retry_risk(markers, retry_risk)
            if self._validate_batch(reserved)[0] != batch:
                raise Denied("Invalid CI dispatch marker")
            intent = {"version": RESERVE_VERSION, "batch": batch,
                      "publication_id": publication, "sha": sha, "attempt": attempt,
                      "markers": reserved}
            if len(canonical(intent)) > RESERVE_BYTES:
                raise LimitExceeded("CI reservation journal exceeds its byte limit")
            write_json(self.project_root / ACTIVITY, uuid.uuid4().hex)
            write_json(self._reserve_path(publication), intent, exclusive=True)
            write_json(self._seek_path(publication), proof)
            for marker in reserved:
                identity = marker["request_id"]
                write_json(self._path(identity, "dispatch"), marker, exclusive=True)
            if before_commit is not None:
                before_commit(list(reserved))
            self._reserve_commit_locked(publication, batch)
            return list(reserved)

    @staticmethod
    def _with_retry_risk(markers: list[dict], retry_risk: dict) -> list[dict]:
        """Bind each retry marker to the set established by locked admission."""
        reserved = []
        for marker in markers:
            if marker["attempt"] == 1:
                reserved.append(marker)
                continue
            workflow, = marker["workflows"]
            reserved.append({**marker, "retry_after_unresolved": retry_risk[workflow]})
        return reserved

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
                or type(record["version"]) is not int or record["version"] != RETIRE_VERSION
                or not isinstance(record["pending"], list)):
            return None, True
        pending = record["pending"]
        if (any(not isinstance(value, str) or not _HEX64.fullmatch(value)
                for value in pending)
                or len(set(pending)) != len(pending)):
            return None, True
        return pending, False

    def _write_seek_pending(self, pending: list[str]) -> None:
        """Publish a complete witness, bounded before any bytes are written."""
        record = {"version": RETIRE_VERSION, "pending": sorted(pending)}
        if len(canonical(record)) > SEEK_BYTES:
            return
        mkdir(self.root / SEEK_DIR)
        write_json(self._seek_pending_path(), record)

    def _unlink_unowned_locked(self, publication_id: str) -> bool:
        """Recheck ownership under the dispatch lock, including on retry."""
        from mizu_development.publication import Publication
        store = Publication._receipt_store_for_id(self.project_root, publication_id)
        for kind in ("receipt", "external"):
            try:
                store.path(kind).lstat()
            except FileNotFoundError:
                continue
            return False
        entries, invalid = self._seek_read(publication_id)
        if invalid:
            raise Denied("Invalid CI request seek index")
        if entries or self.pending_batch(publication_id) is not None:
            return False
        path = self._seek_path(publication_id)
        if entries == []:
            path.unlink()
        # Also finish a previous unlink whose directory sync failed.
        try:
            sync_dir(path.parent)
        except FileNotFoundError:
            if entries is not None:
                raise
        return True

    def _seek_retire_locked(self, publication_id: str) -> None:
        """Retire one proof with ``lock(self.lock)`` already held."""
        if not isinstance(publication_id, str) or not _HEX64.fullmatch(publication_id):
            raise Denied("Invalid publication id for seek retirement")
        try:
            self._unlink_unowned_locked(publication_id)
            return
        except (Denied, OSError):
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
            for publication_id in pending:
                try:
                    retired += self._unlink_unowned_locked(publication_id)
                except (Denied, OSError):
                    remaining.append(publication_id)
            if remaining != pending:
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
        try:
            self._seek_path(publication_id).lstat()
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
                or set(record) != {"version", "publication_id", "entries", "entries_digest"}
                or type(record["version"]) is not int or record["version"] != SEEK_VERSION
                or record["publication_id"] != publication_id
                or not isinstance(record["entries"], list)):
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
        if (record["entries_digest"] != digest(canonical(record["entries"]))
                or entries != sorted(entries, key=lambda pair: (pair[1], pair[0]))
                or len({identity for identity, _ in entries}) != len(entries)):
            return None, True
        return entries, False

    def require_proof(self, publication: str) -> list:
        entries, invalid = self._seek_read(publication)
        if invalid:
            raise Denied("Invalid CI request seek index")
        if entries is None:
            raise Denied("Missing CI request seek proof")
        return entries

    def pins_publication(self, publication: str) -> bool:
        """Check receipt ownership under the dispatch lock, not run validity.

        Any indexed request pins its receipt, even when its outcome is lost.
        Only a validated empty proof and absent reservation establish freedom.
        """
        return bool(self.require_proof(publication)) or self.pending_batch(publication) is not None

    def indexed_dispatches(self, publication, journal=None):
        """Validate proof bindings before spending or reconciling a run."""
        retiring, invalid = self._seek_pending_read()
        if invalid or (retiring and publication in retiring):
            raise Denied("Invalid CI request seek index")
        rows = {}
        for identity, date in self.require_proof(publication):
            marker = self._read(identity, "dispatch")
            if marker is None and journal is not None:
                marker = journal.get(identity)
            row = _unresolved_summary(marker, identity) if marker else None
            if row is None or row["publication_id"] != publication or row["date"] != date:
                raise Denied("Invalid indexed CI dispatch marker; cannot verify preceding attempts")
            row["owner"] = marker.get("batch_id", identity)
            rows[identity] = row
        return rows

    def _batch_proof(self, publication_id, rows, markers, *, check_retry=True):
        """Return the proof and any retry-risk set from one locked history pass."""
        # Fresh reservations recheck the tool preflight under lock. A validated
        # journal already proves that its retry passed that policy decision.
        # Only the journal's own prefix can already be indexed.
        own = {marker["request_id"] for marker in markers}
        sha, attempt = markers[0]["sha"], markers[0]["attempt"]
        names = {marker["workflows"][0] for marker in markers}
        for identity, row in rows.items():
            if (identity not in own and row["sha"] == sha and row["attempt"] >= attempt
                    and row["workflows"][0] in names):
                raise Denied("An overlapping CI workflow attempt may already have spent a run")
        retry_risk = {}
        if check_retry and attempt > 1:
            for name in names:
                retry_risk[name] = self.require_prior_attempts_for_retry(
                    publication_id, sha, name, attempt, rows=rows,
                    allow_unresolved=self.allow_unresolved_retry)
        entries = {key: row["date"] for key, row in rows.items()}
        for marker in markers:
            identity = marker["request_id"]
            date = _unresolved_summary(marker, identity)["date"]  # validated batch
            if entries.setdefault(identity, date) != date:
                raise Denied("Conflicting CI request seek entry")
        return self._seek_preflight(publication_id, list(entries.items())), retry_risk

    def _seek_preflight(self, publication_id: str, entries: list) -> dict:
        prospective = sorted(entries, key=lambda pair: (pair[1], pair[0]))
        index = {"version": SEEK_VERSION, "publication_id": publication_id,
                 "entries": [{"request_id": value, "date": date}
                             for value, date in prospective]}
        index["entries_digest"] = digest(canonical(index["entries"]))
        # Recovery still precedes provider spend; committed replay only reads.
        if len(prospective) > self.policy.record_limit:
            raise Denied("CI request seek proof exceeds record limit")
        if len(canonical(index)) > SEEK_BYTES:
            raise LimitExceeded("CI request seek proof exceeds its byte bound")
        return index

    def _seek_update(self, identity: str, marker: dict) -> None:
        """Grow one publication's writer-owned proof inside the dispatch lock.

        The proof must already exist and be valid; a missing or invalid proof
        fails closed without spending a run. Over-budget growth is refused
        before any byte is written, so no partial proof is left behind.
        """
        row = _unresolved_summary(marker, identity)
        if row is None:
            raise Denied("Invalid CI dispatch marker")
        publication = row["publication_id"]
        self._reject_retired_publication(publication)
        entries = self.require_proof(publication)
        if any(value == identity for value, _ in entries):
            if (identity, row["date"]) not in entries:
                raise Denied("Conflicting CI request seek entry")
            return
        index = self._seek_preflight(publication, [*entries, (identity, row["date"])])
        mkdir(self.root / SEEK_DIR)
        write_json(self._seek_path(publication), index)

    def _establish_empty_locked(self, publication_id: str) -> None:
        """Durably create the proof before exposing the receipt; never reset it."""
        if not isinstance(publication_id, str) or not _HEX64.fullmatch(publication_id):
            raise Denied("Invalid publication ID")
        entries, invalid = self._seek_read(publication_id)
        if invalid:
            raise Denied("Invalid CI request seek index")
        if entries is not None:
            return
        mkdir(self.root / SEEK_DIR)
        write_json(self._seek_path(publication_id), self._seek_preflight(publication_id, []), exclusive=True)
        sync_dir(self.root)
        sync_dir(self.root.parent)

    def _indexed_rows(self, publication_id: str, entries: list, *, sha=None) -> tuple[list, bool]:
        """Revalidate indexed markers and outcomes; exact SHA reads are newest first."""
        matching, invalid = [], False
        for identity, date in entries:
            try:
                marker = self._read(identity, "dispatch")
                row = _unresolved_summary(marker, identity) if marker else None
                if (not row or row["publication_id"] != publication_id or row["date"] != date):
                    invalid = True
                    continue
                if sha is not None and row["sha"] != sha:
                    continue
                dispatched = dt.datetime.fromisoformat(marker["dispatched_at"])
                outcome = self._read(identity, "request")
                if outcome is not None:
                    row = _validated_outcome(outcome, marker, row)
                    if row is None:
                        invalid = True
                        continue
                row["owner"] = marker.get("batch_id", identity)
                row["batch_workflows"] = marker.get("batch_workflows", marker["workflows"])
                matching.append((dispatched.astimezone(dt.timezone.utc), identity, row))
            except Exception:
                invalid = True
        if sha is not None:
            matching.sort(key=lambda item: item[:2], reverse=True)
        return [row for _, _, row in matching], invalid

    def activity(self) -> str:
        """Cheap local identity, not proof the ledger was read or is quiet.

        A ledger with only receipt-owned empty proofs has no activity token
        until the first request; it uses the absent-token generation. The
        directory identity still changes on every request write.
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
            generation = None  # No request activity yet.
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
        ``unresolved``. Only validated no-dispatch outcomes for every prior
        numbered attempt permit a retry. An unreadable result remains
        unresolved, not a reason to hide the request. The rows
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
        directory lists nothing. Unexpected ledger names mark the scan incomplete.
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
                                  "runs", "covered", "state", "attempt", "reason_code")})
        return {"days": days, "total": len(rows), "truncated": len(rows) > len(page),
                "scan_stopped": scan_stopped}

    def matching_many(self, queries) -> dict:
        """Validated request identities for several publication windows.

        Schema: ``queries`` maps opaque keys to ``(publication_ids, not_before)``
        pairs; the result maps the same keys to
        ``{"items": [request_id, ...], "incomplete": bool}`` pages, newest first.
        Each page holds the identities of requests whose ``publication_id`` is
        in that query's set and whose dispatch day is on or after its UTC
        ``not_before`` date. Bounds: every publication is read only through
        its own SEEK_BYTES-bounded proof and its markers/outcomes.
        A missing or invalid proof
        fails closed with ``incomplete`` true and no inferred absence; there
        is no shared scan and no index creation or repair on this path.
        Trust: locally recorded evidence; a dispatch that cannot be validated
        is not an identity and is not returned. A malformed, stale or
        ambiguous proof or candidate makes only pages naming that publication
        incomplete. Invalid dates or filters raise ``Denied``.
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
        # Read each proof once, then merge only the publications each page
        # requested.
        indexed = {}
        for wanted, _ in prepared.values():
            for publication in wanted:
                if publication in indexed:
                    continue
                try:
                    entries = self.require_proof(publication)
                    indexed[publication] = self._indexed_rows(publication, entries)
                except (Denied, LimitExceeded, OSError, ValueError):
                    indexed[publication] = ([], True)
        pages = {}
        for key, (wanted, cutoff) in prepared.items():
            matches = sorted(((row["date"], row["request_id"])
                              for publication in wanted for row in indexed[publication][0]
                              if row["date"] >= cutoff), reverse=True)
            pages[key] = {"items": [identity for _, identity in matches],
                          "incomplete": any(indexed[pub][1] for pub in wanted)}
        return pages

    def matching(self, publication_ids, *, not_before: dt.date) -> dict:
        """Validated request identities for exact publication IDs, newest first.

        Schema: ``{"items": [request_id, ...], "incomplete": bool}``. Items are
        the identities of requests whose ``publication_id`` is in
        ``publication_ids`` and whose dispatch day is on or after the UTC
        ``not_before`` date. Every publication is served only from its own
        writer-owned seek proof; a missing or invalid proof returns no items
        with ``incomplete`` true. There is no shared scan and no index
        creation or repair on this path.
        Trust: locally recorded evidence; a dispatch that cannot be validated
        is not an identity and is not returned. Failure: unreadable evidence
        or an unreadable dispatch marker returns no items with ``incomplete``
        true, because either could hide a match; invalid arguments raise
        ``Denied``.
        """
        return self.matching_many({_MATCHING_KEY: (publication_ids, not_before)})[_MATCHING_KEY]

    def exact_request_state(self, publication_id: str, sha: str) -> dict:
        """Bounded read-only exact-receipt CI request state (Stage-5 reusable).

        Schema: ``{"state", "request_ids", "truncated"}`` where ``state`` is
        ``not_requested`` (proven absence), ``not_dispatched`` (validated
        no-spend), ``unresolved`` (a dispatched request that may still
        produce evidence), ``resolved`` (validated run identities were
        returned; this does not establish terminal CI checks), or ``unknown``
        (invalid, incomplete, or otherwise not safely established; never
        ``not_requested``). ``request_ids`` holds at
        most ``MAX_EXACT_REQUEST_IDS`` validated matching identities,
        newest first; ``truncated`` marks identities omitted by this display
        count. The opening projection may also set it when row-size bounds
        require additional omission; it never asserts lookup completeness.

        Trust: locally recorded evidence only; never infers remote
        inactivity. Bounds: one bounded reservation-journal read, one bounded
        seek-retirement-journal read, one validated seek-index read and
        bounded dispatch/outcome reads per entry in the ``SEEK_BYTES`` proof;
        display holds at most eight identities. Failure: any invalid input, missing index, invalid
        or unreadable marker/outcome, stale index date, pending/invalid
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
        rows, uncertain = self.exact_rows(publication_id, sha)
        states = {row["state"] for row in rows}
        state = next((s for s in ("unresolved", "resolved", "not_dispatched")
                      if s in states), "not_requested")
        return {"state": "unknown" if uncertain else state,
                "request_ids": [row["request_id"] for row in rows[:MAX_EXACT_REQUEST_IDS]],
                "truncated": len(rows) > MAX_EXACT_REQUEST_IDS}

    def exact_batches(self, publication_id: str, sha: str) -> list[dict] | None:
        """Read complete, bounded workflow batches for one exact publication/SHA.

        ``None`` means the request inventory is uncertain or exceeds the exact
        identity bound. States distinguish fully resolved batches, wholly
        not-dispatched batches, mixed partial dispatch, and unresolved outcomes.
        Each returned batch has the validated coverage records and run
        identities needed to prove terminal CI coverage. No provider calls or
        scans outside the receipt-owned seek proof.
        """
        rows, uncertain = self.exact_rows(publication_id, sha)
        if uncertain:
            return None
        grouped = {}
        for row in rows:
            owner = row.get("owner")
            workflows = row.get("batch_workflows")
            if (not isinstance(owner, str) or not _HEX64.fullmatch(owner)
                    or not isinstance(workflows, list) or not workflows):
                return None
            grouped.setdefault(owner, []).append((row, workflows))

        batches = []
        for owner, members in grouped.items():
            expected = members[0][1]
            if any(workflows != expected for _, workflows in members):
                return None
            if (len(members) != len(expected)
                    or {name for row, _ in members for name in row["workflows"]} != set(expected)):
                return None
            covered = None
            runs = []
            states = set()
            for row, _ in members:
                marker = self._read(row["request_id"], "dispatch")
                if (marker is None or _unresolved_summary(marker, row["request_id"]) is None
                        or marker.get("publication_id") != publication_id or marker.get("sha") != sha
                        or marker.get("batch_id", row["request_id"]) != owner):
                    return None
                current_covered = marker.get("covered")
                if covered is None:
                    covered = current_covered
                elif current_covered != covered:
                    return None
                states.add(row["state"])
                if row["state"] == "resolved":
                    outcome = self._read(row["request_id"], "request")
                    validated = _validated_outcome(
                        outcome, marker, _unresolved_summary(marker, row["request_id"]))
                    if validated is None or not validated["runs"]:
                        return None
                    member = {"run_id": validated["runs"][0]["run_id"], "member_id": row["request_id"]}
                    if "terminal" in outcome:
                        member["conclusion"] = outcome["terminal"]["conclusion"]
                    runs.append(member)
            run_ids = [run.get("run_id") for run in runs if isinstance(run, dict)]
            if (not states <= {"unresolved", "resolved", "not_dispatched"}
                    or len(run_ids) != len(runs) or len(set(run_ids)) != len(run_ids)):
                return None
            # A partial batch still requires every dispatched run to settle.
            state = ("unresolved" if "unresolved" in states else
                     "partial" if "resolved" in states and "not_dispatched" in states else
                     "resolved" if "resolved" in states else "not_dispatched")
            batches.append({"request_id": owner, "publication_id": publication_id,
                            "sha": sha, "workflows": expected, "state": state,
                            "runs": runs, "covered": covered or []})
        return batches

    def exact_rows(self, publication_id: str, sha: str) -> tuple[list, bool]:
        """Validated seek rows newest first, plus uncertainty (same bounds as exact_request_state)."""
        if (not isinstance(publication_id, str) or not _HEX64.fullmatch(publication_id)
                or not isinstance(sha, str) or not _HEX_SHA.fullmatch(sha)):
            return [], True
        try:
            journal, reserve_invalid = self._reserve_read(publication_id)
            retirements, retirements_invalid = self._seek_pending_read()
            journal_uncertain = bool(
                reserve_invalid or journal is not None or retirements_invalid
                or (retirements is not None and publication_id in retirements))
        except Exception:
            journal_uncertain = True
        try:
            entries, invalid = self._seek_read(publication_id)
        except Exception:
            return [], True
        if not journal_uncertain and not invalid and entries is None:
            # Only an explicit, exact retirement can replace an empty seek.
            from mizu_development.publication import Publication
            try:
                retired = Publication.retired_entry(self.project_root, publication_id)
                if retired and retired["published_sha"] == sha:
                    return [], False
            except (MizuError, OSError, ValueError, RecursionError):
                return [], True
        if invalid or entries is None:
            return [], True
        rows, invalid = self._indexed_rows(publication_id, entries, sha=sha)
        return rows, journal_uncertain or invalid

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

    def _ledger_names(self, *, strict):
        """Strict scans allow one seek directory and one overflow sentinel."""
        with os.scandir(self.root) as entries:
            if strict:
                entries = islice(entries, self.policy.name_processing_limit + 2)
            for entry in entries:
                name = entry.name
                if name == SEEK_DIR:
                    try:
                        if entry.is_dir(follow_symlinks=False):
                            continue
                    except OSError:
                        pass  # Count as an unknown name; strict scans reject it.
                yield name

    def _rows(self, *, strict=False) -> tuple[list, bool]:
        """Bound name retention and validation; strict consumers cannot skip ambiguity.

        Non-strict reads enumerate the directory to choose a stable lexical
        prefix, but retain at most the configured name limit plus one sentinel.
        """
        maximum = self.policy.name_processing_limit
        try:
            candidates = self._ledger_names(strict=strict)
            if strict:
                names = list(candidates)
                if len(names) > maximum:
                    return [], True
            else:
                names = nsmallest(maximum + 1, candidates)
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
                scan_stopped = True
                continue
            if match.group(1) in seen:
                continue
            seen.add(match.group(1))
            if len(seen) > self.policy.record_limit:
                scan_stopped = True
                break
            identity = match.group(1)
            try:
                record = self._read(identity, "request")
            except (Denied, LimitExceeded, OSError):
                # Invalid outcomes never hide valid markers.
                record = None
            try:
                marker = self._read(identity, "dispatch")
            except (Denied, LimitExceeded, OSError):
                marker = None
            marker_row = None if marker is None else _unresolved_summary(marker, identity)
            if marker_row is None:
                if strict:
                    return [], True
                continue
            # A damaged or missing outcome cannot hide a potentially spent run.
            row = _validated_outcome(record, marker, marker_row) if record is not None else None
            rows.append(row or marker_row)
        rows.sort(key=lambda row: (row["date"], row["request_id"]))
        return rows, scan_stopped


_CORRELATION = {"batch_id", "batch_workflows"}


def _valid_provider(record, singleton, batch):
    """Bind the stored identity to the exact action and batch it names."""
    sha, attempt = record["sha"], record["attempt"]
    workflow, = record["workflows"]
    key = request_id(record["publication_id"], sha, [workflow], attempt)
    if batch == singleton:
        return ("batch_id" not in record and "batch_workflows" not in record
                and record["request_id"] == key)
    names = record.get("batch_workflows")
    try:
        validate_ci_request(sha, names)
    except Denied:
        return False
    return (record.get("batch_id") == batch and workflow in names
            and names == sorted(names)
            and request_id(record["publication_id"], sha, names, attempt) == batch
            and record["request_id"] == member_id(key, batch))


def _validated_outcome(record: dict, marker: dict, row: dict) -> dict | None:
    """Bind the final outcome to an already validated singleton marker."""
    if (not isinstance(record, dict) or record.get("covered") != marker["covered"]
            or any((key in record) != (key in marker) or record.get(key) != marker.get(key)
                   for key in _CORRELATION | {"retry_after_unresolved"})):
        return None
    common = {"request_id", "publication_id", "sha", "workflows", "requested_at"}
    not_dispatched = record.get("outcome") == "not_dispatched"
    fields = common | {"attempt", "covered", "runs"} | _CORRELATION | {"retry_after_unresolved"}
    if "terminal" in record:
        fields.add("terminal")
        terminal = record["terminal"]
        original = {k: v for k, v in record.items() if k != "terminal"}
        if (not_dispatched or not isinstance(terminal, dict) or set(terminal) != {"conclusion", "binding"}
                or terminal["conclusion"] not in ("success", "failure")
                or len(canonical(original)) > RECORD_BYTES
                or terminal["binding"] != digest(canonical([original, terminal["conclusion"]]))):
            return None
    if not_dispatched:
        fields |= {"outcome", "reason_code", "diagnostic"}
        if (not isinstance(record.get("reason_code"), str)
                or record["reason_code"] not in CI_NO_DISPATCH_REASONS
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
        try:
            runs = validate_ci_runs(record.get("runs"), marker["sha"], marker["workflows"])
        except Denied:
            return None
    if (not common <= set(record) or set(record) - fields
            or any(record[key] != marker[key] for key in common - {"requested_at"})
            or type(record.get("attempt")) is not int
            or record["attempt"] != row["attempt"]):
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
    if any(type(entry["rev"]) is not int for entry in record["covered"]):
        return None
    result = {**row, "runs": runs, "state": "not_dispatched" if not_dispatched else "resolved",
              "reason_code": record.get("reason_code")}
    if "terminal" in record:
        result["conclusion"] = record["terminal"]["conclusion"]
    return result


def coverage_decisions(covered):
    """Project ledger rows without charging callers for repeated receipt fields."""
    return [{key: row[key] for key in ("id", "rev", "checks")} for row in covered]


def check_coverage_size(covered):
    if len(canonical(coverage_decisions(covered))) > MAX_COVERED_BYTES:
        raise Denied(f"The covered work-item set exceeds {MAX_COVERED_BYTES} UTF-8 bytes")
    if len(canonical(covered)) > MAX_COVERED_BYTES + PIN_BYTES:
        raise Denied("Receipt-bound coverage too large; submit fewer work items")


def _unresolved_summary(record: dict, identity: str) -> dict | None:
    """One singleton dispatch marker without an outcome, as a day row, or None."""
    fields = {"request_id", "publication_id", "sha", "workflows", "dispatched_at",
              "attempt", "covered"}
    if (not isinstance(record, dict) or not fields <= set(record)
            or set(record) - (fields | _CORRELATION | {"retry_after_unresolved"})):
        return None
    if record["request_id"] != identity:
        return None
    attempt = record["attempt"]
    if type(attempt) is not int or not 1 <= attempt <= MAX_CI_REQUEST_ATTEMPT:
        return None
    if "retry_after_unresolved" in record:
        prior = record["retry_after_unresolved"]
        if attempt == 1 or not isinstance(prior, list):
            return None
        prior_ids, ordering = set(), []
        for entry in prior:
            if (not isinstance(entry, list) or len(entry) != 2
                    or not isinstance(entry[0], str) or not _HEX64.fullmatch(entry[0])
                    or type(entry[1]) is not int or not 1 <= entry[1] < attempt
                    or entry[0] in prior_ids):
                return None
            prior_ids.add(entry[0])
            ordering.append((entry[1], entry[0]))
        if ordering != sorted(ordering):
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
    if len(workflows) != 1:
        return None
    batch = record.get("batch_id", expected)
    if "batch_id" in record and (not isinstance(batch, str) or not _HEX64.fullmatch(batch)
                                 or batch == expected):
        return None
    if member_id(expected, batch) != identity or not _valid_provider(record, expected, batch):
        return None
    covered = record["covered"]
    if not isinstance(covered, list) or len(covered) > MAX_COVERED_ITEMS:
        return None
    try:
        check_coverage_size(covered)
    except (Denied, KeyError, ValueError, TypeError):
        return None
    items = []
    for entry in covered:
        if (not isinstance(entry, dict)
                or set(entry) != {"id", "rev", "kind", "publication_id", "branch", "sha", "checks"}
                or entry["kind"] != "ci" or entry["publication_id"] != record["publication_id"]
                or entry["sha"] != record["sha"]
                or not isinstance(entry["id"], str) or not entry["id"]
                or type(entry["rev"]) is not int or entry["rev"] < 1):
            return None
        from mizu_development.ci_waits import _check_names
        try:
            check_branch(entry["branch"])
            _check_names(entry["checks"])
        except Denied:
            return None
        items.append({"id": entry["id"], "rev": entry["rev"]})
    return {"date": date,
            "request_id": identity, "publication_id": record["publication_id"],
            "sha": record["sha"], "workflows": list(workflows), "runs": [],
            "covered": items, "attempt": attempt, "state": "unresolved",
            "reason_code": None}
