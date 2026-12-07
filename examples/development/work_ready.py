"""Conservative, pre-cutover queue projection of role-ready work candidates."""
from __future__ import annotations

from collections.abc import Mapping
import datetime as dt
import hashlib
import heapq
import re

from convert_work import ConversionError, ITEM_ID, MESSAGE_ID, canonical, timestamp
from mizu.work_item_seed import MAX_ORIGIN_CHARS
from mizu.work_item_waits import stored_wait as validate_stored_wait
from work_object_waits import exact_work_reader, object_wait_target
from work_outside_fact_liveness import (
    _wait_observation,
    observe_outside_fact_wait,
    outside_fact_queue_supported,
)
import work_view

MAX_PAGE_ROWS = 100
MAX_CURSOR_CHARS = 67
MAX_ACTIVE = 2 * work_view.MAX_PAGES * work_view.MAX_ROWS  # candidates and activations
STATUS_ORDER = {"doing": 0, "blocked": 1, "open": 2}
_CURSOR_TIME = re.compile(r"-?(?:0|[1-9][0-9]{0,17})\Z")
_ROLE = re.compile(r"role:[a-z][a-z0-9_-]{0,62}\Z")
_DIGEST = re.compile(r"[0-9a-f]{64}\Z")
_HOST_RECORD = re.compile(r"host/[a-z][a-z0-9_-]{0,62}/[0-9a-f]{64}\Z")


def _is_digest(value):
    return isinstance(value, str) and _DIGEST.fullmatch(value) is not None


def _validate_ci_wait(wait):
    """Validate a stored receipt-pinned ``ci`` wait in normalized form."""
    from mizu import ci_waits, vcs
    from mizu.publication import SHA
    from mizu.smoke_refs import validate_refs

    # WorkItems._stored_wait strips, validates and reattaches this outer field
    # around the core ci_waits.normalize(..., stored=True) schema.
    allowed = {"kind", "publication_id", "branch", "sha", "checks", "smoke_refs"}
    required = {"kind", "publication_id", "branch", "sha", "checks"}
    if (not isinstance(wait, dict) or wait.get("kind") != "ci"
            or set(wait) - allowed or not required <= set(wait)):
        raise ConversionError("invalid ready-work ci wait")
    if not _is_digest(wait["publication_id"]):
        raise ConversionError("invalid ready-work ci wait")
    try:
        vcs.check_branch(wait["branch"])
    except Exception as exc:
        raise ConversionError("invalid ready-work ci wait branch") from exc
    if not isinstance(wait["sha"], str) or SHA.fullmatch(wait["sha"]) is None:
        raise ConversionError("invalid ready-work ci wait SHA")
    checks = wait["checks"]
    try:
        ci_waits._check_names(checks)
    except Exception as exc:
        raise ConversionError("invalid ready-work ci wait checks") from exc
    if checks != sorted(checks):
        raise ConversionError("invalid ready-work ci wait check order")
    normalized = {"kind": "ci", "publication_id": wait["publication_id"],
                  "branch": wait["branch"], "sha": wait["sha"], "checks": list(checks)}
    if "smoke_refs" in wait:
        try:
            normalized["smoke_refs"] = validate_refs(wait["smoke_refs"])
        except Exception as exc:
            raise ConversionError("invalid ready-work ci wait smoke_refs") from exc
    return normalized


def _ci_verdict(wait, evidence):
    """Assess receipt-pinned CI evidence as ``due``, ``pending`` or unknown."""
    if not isinstance(evidence, dict):
        return None
    receipt = evidence.get("publication")
    if (not isinstance(receipt, dict)
            or receipt.get("publication_id") != wait["publication_id"]
            or receipt.get("branch") != wait["branch"]
            or receipt.get("published_sha") != wait["sha"]
            or not _is_digest(receipt.get("code_digest"))):
        return None
    if evidence.get("branch") != wait["branch"] or evidence.get("sha") != wait["sha"]:
        return None
    if (evidence.get("complete") is not True
            or evidence.get("truncated") is not False
            or evidence.get("scan_stopped") is not False
            or "cursor" not in evidence or evidence.get("cursor") is not None):
        return None
    # Reuse the wait resolver's exact check parsing and terminal rules. Only
    # success/failure is terminal; a complete exact set with other observed
    # states remains pending. Parse failures and partial/ambiguous sets are
    # unknown rather than pending or due.
    from mizu import ci_waits
    try:
        diagnostics = ci_waits.diagnose(wait, evidence)
        terminal = ci_waits.terminal(wait, evidence)
    except Exception:
        return None
    observations = [entry.get("observation") for entry in diagnostics]
    if terminal is not None:
        return "due"
    if (len(observations) == len(wait["checks"])
            and all(state in ("terminal", "nonterminal") for state in observations)):
        return "pending"
    return None


def _validate_publication_ci_wait(wait):
    """Validate the outer stored ``publication_ci`` wait, including smoke refs."""
    from mizu import ci_waits, vcs
    from mizu.smoke_refs import validate_refs

    allowed = {"kind", "snapshot_id", "code_digest", "branch", "checks", "smoke_refs"}
    required = {"kind", "snapshot_id", "code_digest", "branch", "checks"}
    if (not isinstance(wait, dict) or wait.get("kind") != "publication_ci"
            or set(wait) - allowed or not required <= set(wait)):
        raise ConversionError("invalid ready-work publication_ci wait")
    if not _is_digest(wait["snapshot_id"]) or not _is_digest(wait["code_digest"]):
        raise ConversionError("invalid ready-work publication_ci snapshot binding")
    try:
        vcs.check_branch(wait["branch"])
        ci_waits._check_names(wait["checks"])
    except Exception as exc:
        raise ConversionError("invalid ready-work publication_ci branch or checks") from exc
    if wait["checks"] != sorted(wait["checks"]):
        raise ConversionError("invalid ready-work publication_ci check order")
    normalized = {"kind": "publication_ci", "snapshot_id": wait["snapshot_id"],
                  "code_digest": wait["code_digest"], "branch": wait["branch"],
                  "checks": list(wait["checks"])}
    if "smoke_refs" in wait:
        try:
            normalized["smoke_refs"] = validate_refs(wait["smoke_refs"])
        except Exception as exc:
            raise ConversionError("invalid ready-work publication_ci smoke_refs") from exc
    return normalized


def _publication_outcome_is_exact(wait, row, record):
    """Check the trusted observer's host outcome against this exact waiter."""
    # The injected observer authenticates and validates the host source record;
    # this projection independently binds its returned envelope to the candidate.
    fields = {"kind", "trust", "work_item", "rev", "holder", "snapshot_id",
              "code_digest", "wait_digest", "source_record", "source_digest",
              "outcome", "observed_at"}
    if (not isinstance(record, dict) or set(record) != fields
            or record.get("kind") != "publication_outcome"
            or record.get("trust") != "host-record"
            or record.get("work_item") != row["id"]
            or type(record.get("rev")) is not int or record["rev"] != row["rev"]
            or record.get("holder") != row["holder"]
            or record.get("snapshot_id") != wait["snapshot_id"]
            or record.get("code_digest") != wait["code_digest"]
            or record.get("wait_digest") != hashlib.sha256(canonical(wait)).hexdigest()
            or not isinstance(record.get("source_record"), str)
            or _HOST_RECORD.fullmatch(record["source_record"]) is None
            or not record["source_record"].endswith("/" + wait["snapshot_id"])
            or not _is_digest(record.get("source_digest"))):
        return False
    try:
        timestamp(record.get("observed_at"), "ready-work publication outcome observed_at")
    except ConversionError:
        return False
    outcome = record.get("outcome")
    if not isinstance(outcome, dict):
        return False
    if outcome.get("outcome") == "refused":
        return (set(outcome) == {"outcome", "reason"}
                and isinstance(outcome.get("reason"), str)
                and bool(outcome["reason"].strip()) and "\x00" not in outcome["reason"])
    if outcome.get("outcome") == "superseded":
        replacement = outcome.get("replacement")
        return (set(outcome) == {"outcome", "replacement"}
                and isinstance(replacement, dict)
                and set(replacement) == {"snapshot_id", "code_digest"}
                and _is_digest(replacement.get("snapshot_id"))
                and replacement["snapshot_id"] != wait["snapshot_id"]
                and _is_digest(replacement.get("code_digest")))
    return False


def _validate_proposal_merged_wait(wait):
    """Validate the exact normalized stored ``proposal_merged`` wait shape."""
    from mizu import vcs
    from mizu.smoke_refs import validate_refs

    allowed = {"kind", "publication_id", "proposal_id", "head", "base", "smoke_refs"}
    required = allowed - {"smoke_refs"}
    if (not isinstance(wait, dict) or wait.get("kind") != "proposal_merged"
            or set(wait) - allowed or not required <= set(wait)):
        raise ConversionError("invalid ready-work proposal_merged wait")
    if not _is_digest(wait["publication_id"]):
        raise ConversionError("invalid ready-work proposal_merged publication id")
    proposal_id = wait["proposal_id"]
    if not isinstance(proposal_id, str) or not 1 <= len(proposal_id) <= 128:
        raise ConversionError("invalid ready-work proposal_merged proposal id")
    try:
        vcs._reject_terminal_controls(proposal_id, "invalid proposal id")
        endpoints = {name: vcs._check_endpoint(wait[name]) for name in ("head", "base")}
    except Exception as exc:
        raise ConversionError("invalid ready-work proposal_merged endpoint") from exc
    if any(set(endpoint) != {"repo", "ref", "sha"} for endpoint in endpoints.values()):
        raise ConversionError("invalid ready-work proposal_merged endpoint")
    normalized = {"kind": "proposal_merged", "publication_id": wait["publication_id"],
                  "proposal_id": proposal_id, **endpoints}
    if "smoke_refs" in wait:
        try:
            normalized["smoke_refs"] = validate_refs(wait["smoke_refs"])
        except Exception as exc:
            raise ConversionError("invalid ready-work proposal_merged smoke_refs") from exc
    return normalized


def _proposal_merged_verdict(wait, row, evidence):
    """Assess complete proposal facts and the exact host-recorded merge result."""
    fields = {"work_item", "rev", "holder", "wait_digest", "observation_id",
              "proposal", "merge_record", "complete", "truncated", "scan_stopped", "cursor"}
    if (not isinstance(evidence, dict) or set(evidence) != fields
            or evidence.get("work_item") != row["id"]
            or type(evidence.get("rev")) is not int or evidence["rev"] != row["rev"]
            or evidence.get("holder") != row["holder"]
            or evidence.get("wait_digest") != hashlib.sha256(canonical(wait)).hexdigest()
            or not isinstance(evidence.get("observation_id"), str)
            or MESSAGE_ID.fullmatch(evidence["observation_id"]) is None
            or evidence.get("complete") is not True
            or evidence.get("truncated") is not False
            or evidence.get("scan_stopped") is not False
            or "cursor" not in evidence or evidence.get("cursor") is not None):
        return None
    proposal = evidence.get("proposal")
    if (not isinstance(proposal, dict) or set(proposal) != {"id", "state", "head", "base"}
            or proposal.get("id") != wait["proposal_id"]
            or proposal.get("head") != wait["head"] or proposal.get("base") != wait["base"]):
        return None
    from mizu import vcs
    state = proposal.get("state")
    if not isinstance(state, str) or state not in vcs.PROPOSAL_STATES:
        return None
    record = evidence.get("merge_record")
    if state in {"open", "closed"}:
        return "pending" if record is None else None
    if (state != "merged" or not isinstance(record, dict)
            or set(record) != {"envelope", "record_digest"}):
        return None
    envelope, record_digest = record["envelope"], record["record_digest"]
    if not isinstance(envelope, dict) or set(envelope) != {
            "schema", "id", "kind", "created_at", "writer", "subject", "payload"}:
        return None
    expected_subject = {"work_item": row["id"], "rev": row["rev"], "holder": row["holder"]}
    expected_payload = {**expected_subject, "kind": "proposal_merged",
                        "trust": "external-untrusted", "wait": wait, "state": "merged"}
    if (type(envelope.get("schema")) is not int or envelope["schema"] != 1
            or envelope.get("id") != f"proposal-wait:{row['id']}:{row['rev']}"
            or envelope.get("kind") != "proposal.wait"
            or envelope.get("writer") != "host.vcs"
            or envelope.get("subject") != expected_subject
            or envelope.get("payload") != expected_payload
            or not _is_digest(record_digest)):
        return None
    try:
        timestamp(envelope.get("created_at"), "ready-work proposal merge record created_at")
        computed = hashlib.sha256(canonical(envelope)).hexdigest()
    except (ConversionError, TypeError, ValueError, RecursionError):
        return None
    return "due" if computed == record_digest else None


def _publication_ci_exact_verdict(wait, row, evidence):
    """Assess one exact snapshot publication/status observation."""
    fields = {"snapshot", "publication_state", "receipt_matches", "publication",
              "status", "publication_outcome", "complete", "truncated",
              "scan_stopped", "cursor"}
    if (not isinstance(evidence, dict) or set(evidence) != fields
            or evidence.get("complete") is not True
            or evidence.get("truncated") is not False
            or evidence.get("scan_stopped") is not False
            or "cursor" not in evidence or evidence.get("cursor") is not None
            or type(evidence.get("receipt_matches")) is not int):
        return None
    snapshot = evidence.get("snapshot")
    if (not isinstance(snapshot, dict) or set(snapshot) != {"id", "code_digest"}
            or snapshot.get("id") != wait["snapshot_id"]
            or snapshot.get("code_digest") != wait["code_digest"]):
        return None
    state = evidence.get("publication_state")
    receipt, status = evidence.get("publication"), evidence.get("status")
    outcome = evidence.get("publication_outcome")
    if (state is None and evidence["receipt_matches"] == 0
            and receipt is None and status is None
            and _publication_outcome_is_exact(wait, row, outcome)):
        return "due"
    if not isinstance(state, str):
        return None
    if (state in {"awaiting_review", "approved_queued"}
            and evidence["receipt_matches"] == 0
            and receipt is None and status is None and outcome is None):
        # Pending is proven by an explicit exact publication state, never by a
        # missing receipt alone.
        return "pending"
    if (state == "published" and evidence["receipt_matches"] == 1
            and isinstance(receipt, dict) and isinstance(status, dict) and outcome is None):
        from mizu.publication import SHA
        if (not _is_digest(receipt.get("publication_id"))
                or receipt.get("branch") != wait["branch"]
                or receipt.get("code_digest") != wait["code_digest"]
                or ("snapshot_id" in receipt and receipt["snapshot_id"] != wait["snapshot_id"])
                or not isinstance(receipt.get("published_sha"), str)
                or SHA.fullmatch(receipt["published_sha"]) is None
                or set(status) != {"branch", "sha", "complete", "truncated",
                                   "scan_stopped", "cursor", "checks"}):
            return None
        receipt_wait = {"kind": "ci", "publication_id": receipt["publication_id"],
                        "branch": wait["branch"], "sha": receipt["published_sha"],
                        "checks": wait["checks"]}
        return _ci_verdict(receipt_wait, {**status, "publication": receipt})
    return None


_DESCENDANT_SECTION_FIELDS = {"work_item", "rev", "holder", "snapshot_id",
                              "code_digest", "branch", "wait_digest",
                              "ci_wait_descendants", "complete", "truncated",
                              "scan_stopped", "cursor", "candidates"}
_DESCENDANT_CANDIDATE_FIELDS = {"snapshot", "ancestry_distance", "ancestry_proof",
                                "receipt_matches", "publication", "status"}


def _descendant_candidate_verdict(wait, candidate):
    """Validate one strict-descendant candidate and assess its CI checks.

    Returns ``"due"`` for a verified terminal candidate, ``"pending"`` for a
    verified complete nonterminal candidate, and ``None`` for any missing,
    ambiguous, malformed, incomplete, mismatched or unavailable evidence.
    Ancestry is proven only by the trusted observer's explicit distance and
    proof digest; history order is never ancestry. The descendant receipt
    must carry the mandatory ``snapshot_id`` equal to the candidate snapshot
    id.
    """
    from mizu.publication import SHA
    if (not isinstance(candidate, dict) or set(candidate) != _DESCENDANT_CANDIDATE_FIELDS):
        return None
    snapshot = candidate.get("snapshot")
    if (not isinstance(snapshot, dict) or set(snapshot) != {"id", "code_digest"}
            or not _is_digest(snapshot.get("id"))
            or not _is_digest(snapshot.get("code_digest"))
            or snapshot.get("id") == wait["snapshot_id"]):
        return None
    distance = candidate.get("ancestry_distance")
    if type(distance) is not int or distance <= 0:
        return None
    if not _is_digest(candidate.get("ancestry_proof")):
        return None
    if type(candidate.get("receipt_matches")) is not int or candidate["receipt_matches"] != 1:
        return None
    receipt, status = candidate.get("publication"), candidate.get("status")
    if (not isinstance(receipt, dict)
            or not _is_digest(receipt.get("publication_id"))
            or receipt.get("branch") != wait["branch"]
            or receipt.get("code_digest") != snapshot.get("code_digest")
            or receipt.get("snapshot_id") != snapshot.get("id")
            or not isinstance(receipt.get("published_sha"), str)
            or SHA.fullmatch(receipt["published_sha"]) is None):
        return None
    if (not isinstance(status, dict)
            or set(status) != {"branch", "sha", "complete", "truncated",
                               "scan_stopped", "cursor", "checks"}):
        return None
    receipt_wait = {"kind": "ci", "publication_id": receipt["publication_id"],
                    "branch": wait["branch"], "sha": receipt["published_sha"],
                    "checks": wait["checks"]}
    return _ci_verdict(receipt_wait, {**status, "publication": receipt})


def _descendant_section_verdict(wait, row, section, *, descendant_budget=None):
    """Validate the bounded descendant-observation section.

    Returns ``(has_terminal, proved_empty_or_nonterminal)`` on a fully valid
    section, or ``None`` when any binding, coverage flag, candidate, check
    result, or ordering is missing, ambiguous, malformed, incomplete,
    mismatched, or unavailable. Candidates must appear in strictly increasing
    snapshot id order; duplicates, equal ids, or decreasing ids are
    unsupported and history order never proves ancestry. Every candidate is
    validated even after a terminal match so duplicates and incomplete rows
    cannot hide behind ordering. The caller-supplied per-observation
    ``descendant_budget`` bounds ``len(candidates)`` before any candidate is
    assessed; a missing/invalid bound or an over-budget list is unsupported.
    """
    if (not isinstance(section, dict) or set(section) != _DESCENDANT_SECTION_FIELDS):
        return None
    if (section.get("work_item") != row["id"]
            or type(section.get("rev")) is not int or section["rev"] != row["rev"]
            or section.get("holder") != row["holder"]
            or section.get("snapshot_id") != wait["snapshot_id"]
            or section.get("code_digest") != wait["code_digest"]
            or section.get("branch") != wait["branch"]
            or section.get("wait_digest") != hashlib.sha256(canonical(wait)).hexdigest()
            or section.get("ci_wait_descendants") is not True
            or section.get("complete") is not True
            or section.get("truncated") is not False
            or section.get("scan_stopped") is not False
            or "cursor" not in section or section.get("cursor") is not None):
        return None
    if type(descendant_budget) is not int or descendant_budget < 1:
        return None
    candidates = section.get("candidates")
    if not isinstance(candidates, list):
        return None
    if len(candidates) > descendant_budget:
        return None
    seen = set()
    prev = None
    has_terminal = False
    for candidate in candidates:
        snapshot = candidate.get("snapshot") if isinstance(candidate, dict) else None
        snapshot_id = snapshot.get("id") if isinstance(snapshot, dict) else None
        if not isinstance(snapshot_id, str) or snapshot_id in seen:
            return None
        if prev is not None and snapshot_id <= prev:
            return None
        seen.add(snapshot_id)
        prev = snapshot_id
        verdict = _descendant_candidate_verdict(wait, candidate)
        if verdict == "due":
            has_terminal = True
        elif verdict != "pending":
            return None
    return (has_terminal, True)


def _publication_ci_verdict(wait, row, evidence, *, ci_wait_descendants=False,
                            descendant_budget=None):
    """Assess exact and, when enabled, strict-descendant CI evidence.

    With ``ci_wait_descendants=False`` this is the exact-only observation:
    any descendant section is rejected and descendant evidence never makes a
    waiter due or pending. With ``ci_wait_descendants=True`` a verified exact
    terminal result is independently sufficient due even when descendant
    coverage is absent, invalid, or over-budget, and a fully verified
    strict-descendant terminal candidate is due even when the exact pin's
    state/status is unknown, provided the descendant section's own bindings,
    proof, receipt, and checks validate within the caller-supplied
    per-observation ``descendant_budget``. Otherwise the response must carry
    a separate bounded ``descendants`` observation bound to this item
    id/revision/holder, the original snapshot id/digest/branch, and the
    canonical wait digest, with its own
    complete/nontruncated/nonstopped/null-cursor coverage and at most
    ``descendant_budget`` candidates assessed before any iteration. Exact
    pending alone is never pending when descendants are enabled: pending
    additionally requires the complete descendant view to prove no terminal
    candidate (a complete empty view or all complete nonterminal candidate
    views). Missing, invalid-bound, over-budget, or incomplete descendant
    data never justifies pending.
    """
    if ci_wait_descendants is False:
        return _publication_ci_exact_verdict(wait, row, evidence)
    if ci_wait_descendants is not True:
        return None
    fields = {"snapshot", "publication_state", "receipt_matches", "publication",
              "status", "publication_outcome", "complete", "truncated",
              "scan_stopped", "cursor", "descendants"}
    if not isinstance(evidence, dict) or set(evidence) - fields:
        return None
    exact_keys = fields - {"descendants"}
    if not exact_keys <= set(evidence):
        return None
    exact_evidence = {key: evidence[key] for key in exact_keys}
    exact = _publication_ci_exact_verdict(wait, row, exact_evidence)
    if exact == "due":
        return "due"
    if set(evidence) != fields:
        return None
    section = _descendant_section_verdict(wait, row, evidence.get("descendants"),
                                           descendant_budget=descendant_budget)
    if section is None:
        return None
    has_terminal, _ = section
    if has_terminal:
        return "due"
    if exact == "pending" and not has_terminal:
        return "pending"
    return None


class _ReverseKey:
    """Let a min-heap retain the greatest key at its root."""

    def __init__(self, value):
        self.value = value

    def __lt__(self, other):
        return self.value > other.value


def _timestamp_order(value):
    """Return exact UTC microseconds, matching the store's ready-page key."""
    moment = timestamp(value, "ready-work created_at")
    try:
        delta = moment - dt.datetime(1, 1, 1, tzinfo=dt.timezone.utc)
    except (OverflowError, TypeError, ValueError) as exc:
        raise ConversionError("invalid ready-work created_at") from exc
    return ((delta.days * 86400 + delta.seconds) * 1_000_000) + delta.microseconds


def _cursor_key(cursor):
    if cursor is None:
        return None
    if not isinstance(cursor, str) or len(cursor) > MAX_CURSOR_CHARS:
        raise ConversionError("invalid ready-work cursor")
    parts = cursor.split("|")
    if (len(parts) != 4 or parts[0] != "wr2" or parts[1] not in STATUS_ORDER
            or not ITEM_ID.fullmatch(parts[3])):
        raise ConversionError("invalid ready-work cursor")
    if parts[2] == "-":
        instant_rank, instant = 1, 0
    elif _CURSOR_TIME.fullmatch(parts[2]):
        instant_rank, instant = 0, int(parts[2])
    else:
        raise ConversionError("invalid ready-work cursor")
    return STATUS_ORDER[parts[1]], instant_rank, instant, int(parts[3][3:], 16)


def _principal(value):
    return value is None or (isinstance(value, str) and _ROLE.fullmatch(value) is not None)


def _origin(value):
    try:
        if value is None:
            return True
        if isinstance(value, str):
            return (1 <= len(value) <= MAX_ORIGIN_CHARS and value.strip()
                    and "\x00" not in value)
        # Stored legacy dict origins use the same bound on canonical bytes as the store.
        return isinstance(value, dict) and len(canonical(value)) <= MAX_ORIGIN_CHARS
    except (TypeError, ValueError, RecursionError):
        return False


def _row(entry):
    if (not isinstance(entry, dict) or not isinstance(entry.get("view"), dict)
            or not isinstance(entry.get("item"), str) or not ITEM_ID.fullmatch(entry["item"])
            or not isinstance(entry.get("seed_event"), str)
            or not MESSAGE_ID.fullmatch(entry["seed_event"])
            or not isinstance(entry.get("id"), str)
            or not MESSAGE_ID.fullmatch(entry["id"])):
        raise ConversionError("malformed ready-work catalog candidate")
    view = entry["view"]
    if (view.get("item") != entry["item"]
            or not isinstance(view.get("status"), str) or view["status"] not in STATUS_ORDER
            or type(view.get("rev")) is not int or not 1 <= view["rev"] <= 256
            or not isinstance(view.get("title"), str) or not 1 <= len(view["title"]) <= 200
            or not view["title"].strip() or "\x00" in view["title"]
            or not _principal(view.get("holder")) or not _origin(view.get("origin"))):
        raise ConversionError("invalid ready-work item view")
    wait = view.get("wait")
    if wait is not None and (view["status"] not in {"blocked", "doing"}
                             or not isinstance(wait, dict)
                             or not isinstance(wait.get("kind"), str)):
        raise ConversionError("invalid ready-work wait")
    if view["status"] == "doing" and view.get("holder") is None:
        raise ConversionError("doing work has no holder")
    if view["status"] == "blocked" and not isinstance(wait, dict):
        raise ConversionError("blocked work has no validated wait")
    created_order = (_timestamp_order(view["created_at"]) if "created_at" in view else None)
    row = {"id": entry["item"], "title": view["title"], "origin": view.get("origin"),
           "status": view["status"], "rev": view["rev"], "holder": view.get("holder"),
           "ordering_fallback": created_order is None}
    if created_order is not None:
        row["created_at"] = view["created_at"]
    if "wait_resolution" in view:
        row["wait_resolution"] = view["wait_resolution"]
    key = (STATUS_ORDER[view["status"]], 1 if created_order is None else 0,
           0 if created_order is None else created_order, int(entry["item"][3:], 16))
    return view, row, key


def _cursor_token(row):
    instant = "-" if "created_at" not in row else str(_timestamp_order(row["created_at"]))
    return f"wr2|{row['status']}|{instant}|{row['id']}"


def project_ready(catalog: dict, *, role: str, capacity_limit: int,
                  limit: int = 25, cursor: str | None = None,
                  queue_query=None, schema: dict | None = None,
                  snapshot_lookup=None, message_lookup=None,
                  replay_budget: int | None = None,
                  current_snapshot_id: str | None = None,
                  queue_declarations: Mapping | None = None,
                  outside_fact_budget: int | None = None,
                  current_time: str | None = None,
                  ci_status_lookup=None,
                  ci_budget: int | None = None,
                  publication_ci_status_lookup=None,
                  publication_ci_branch: str | None = None,
                  publication_ci_budget: int | None = None,
                  ci_wait_descendants: bool | None = None,
                  publication_ci_descendant_budget: int | None = None,
                  proposal_merged_status_lookup=None,
                  proposal_merged_budget: int | None = None) -> dict:
    """Project ready candidates with bounded, preparation-only wait evidence slices.

    The global catalog is mandatory; active work-item and catalog message IDs
    must be unique, with duplicates rejected before readiness observations. Open
    work and held doing work without a wait are decided exactly. Role-visible
    blocked or wait-bearing doing work
    with an exact ``object_resolved`` work-item subject is revalidated through a
    readiness-specific exact queue replay (``work_view.project_thread`` with the
    injected trusted, authorized, non-consuming ``queue_query``,
    ``snapshot_lookup`` and ``message_lookup``): a validated terminal
    ``done``/``dropped`` target is due and included preserving the recorded
    ``blocked``/``doing`` status, a validated active target is known pending and
    excluded, and an absent, malformed, unavailable or ambiguous replay is
    excluded with coverage incomplete. Role-visible blocked or held-doing work
    with an exact ``code_change`` wait has a separate preparation-only exact
    snapshot comparison that never touches the queue: the recorded baseline
    ``wait.digest`` and the explicit caller-supplied ``current_snapshot_id``
    must both be 64-hex digests, and the already injected trusted
    ``snapshot_lookup`` is asked for exactly that snapshot id (never local
    files, environment or wall-clock). The binding is accepted only when the
    returned record's ``id`` equals the requested id and its ``code_digest``
    is a valid 64-hex digest; an equal digest proves the wait pending and the
    candidate is excluded without coverage loss, while a different digest
    proves changed code and the candidate is due and included preserving the
    recorded ``blocked``/``doing`` status and wait. Missing, malformed,
    unavailable, mismatched or untrusted binding evidence excludes that
    candidate with coverage incomplete, never promoting it. The code-change
    slice spends no object-wait ``replay_budget`` and performs no queue replay.
    Role-visible blocked or held-doing work with a validated ``outside_fact`` wait
    has a separate preparation-only exact observation that queries only the
    wait-named queue's declared ``body.outside_fact_digest`` index via
    ``work_outside_fact_liveness.observe_outside_fact_wait`` with the injected
    trusted, authorized, non-consuming ``queue_query`` and the caller-supplied
    ``queue_declarations``: the SHA-256 of the exact UTF-8 ``observation`` text
    must match the declared digest index, the stored row's digest and verbatim
    ``body.body`` text must both match, and the author must be ``host`` or
    ``operator``. Only exactly one due live match is due and included preserving
    the recorded ``blocked``/``doing`` status and wait; unknown, no match,
    missing or malformed index/digest, duplicate/ambiguous, removed/pending, or
    unavailable evidence excludes that candidate with coverage incomplete, never
    promoting it and never inferring source-wide absence or turning unknown
    into pending/due. The outside-fact slice spends no object-wait
    ``replay_budget`` and performs no work-thread replay. Role-visible blocked
    or held-doing work with a validated ``deadline`` wait has a separate
    preparation-only instant comparison that never touches the queue and spends
    no budget: the stored wait must equal its validated form (optional
    ``smoke_refs`` must also validate), and the explicit caller-supplied
    timezone-aware ``current_time`` is validated and parsed once with the
    existing trusted instant parser (never wall-clock, time, or environment).
    When ``now >= wait.at`` the wait is due and the candidate is included
    preserving the recorded ``blocked``/``doing`` status and wait, while a
    valid future deadline is pending and excluded without coverage loss.
    Missing, malformed, or unavailable ``current_time`` or wait evidence
    excludes that candidate with coverage incomplete, never promoting it, while
    known no-wait results are preserved; no queue queries or replay budgets are
    needed. Role-visible blocked or held-doing work with a validated ``ci``
    wait has a separate preparation-only exact status lookup that never touches
    the queue and never dispatches CI: the stored wait must equal the
    authoritative outer stored form: core ``kind``, ``publication_id``,
    ``branch``, ``sha`` and sorted ``checks``, plus optional validated
    ``smoke_refs``. The injected
    trusted, authorized, non-consuming ``ci_status_lookup`` is asked for exactly
    that wait's ``publication_id`` (never direct VCS/network calls). The
    returned normalized envelope must include a ``publication`` receipt with
    the matching ``publication_id``, ``branch``, ``published_sha`` and a valid
    ``code_digest``; its explicit status ``branch``/``sha`` must also match the
    wait. A complete status view explicitly carries ``complete=True``,
    ``truncated=False``, ``scan_stopped=False`` and ``cursor=None``; missing
    completeness fields are unknown. Checks are validated and assessed with
    the established ``mizu.ci_waits`` parser and terminal semantics: one exact
    row per named check, all at the pinned SHA, with complete status coverage.
    When every selected row is terminal
    ``success`` or ``failure`` the wait is due and the candidate is included
    preserving the recorded ``blocked``/``doing`` status and wait, while a
    complete exact set containing recognized nonterminal rows is pending and
    excluded without coverage loss. Missing, duplicated, wrong-SHA, malformed,
    incomplete, mismatched or unavailable evidence excludes that candidate with
    coverage incomplete, never promoting it, while known no-wait results are
    kept. The ``ci`` slice spends no ``replay_budget`` or ``outside_fact_budget``
    and performs no queue replay. Role-visible blocked or held-doing work with a
    validated ``publication_ci`` wait has a separate preparation-only exact
    snapshot/publication/status observation, with no VCS call or CI dispatch. Its
    stored outer form is ``kind``, ``snapshot_id``, ``code_digest``, ``branch``
    and sorted ``checks``, plus optional validated ``smoke_refs``; any extra or
    malformed field is unsupported before lookup or budget use. The injected
    trusted, authorized, non-consuming ``publication_ci_status_lookup`` receives
    an exact request carrying the snapshot and digest, branch, item id/revision,
    holder, SHA-256 digest of the normalized stored wait, and the explicit
    strict-boolean ``ci_wait_descendants`` policy (never a silent exact-only
    default; the configured runtime default does not apply here), plus the
    explicit positive ``publication_ci_descendant_budget`` bound when
    ``ci_wait_descendants`` is true. Its response must
    have exactly ``snapshot``, ``publication_state``, ``receipt_matches``,
    ``publication``, ``status``, ``publication_outcome``, ``complete``,
    ``truncated``, ``scan_stopped`` and ``cursor`` when ``ci_wait_descendants``
    is false, with no descendant section accepted. When ``ci_wait_descendants``
    is true the response must carry exactly those exact fields plus a separate
    bounded ``descendants`` observation with at most
    ``publication_ci_descendant_budget`` candidates; receipt-pinned ``ci``
    semantics never change. ``snapshot`` is exactly
    ``{id, code_digest}``. ``receipt_matches`` is the complete count of immutable
    receipts matching the exact snapshot/digest/branch tuple; count one returns
    that unique receipt. Complete views require ``complete=True``,
    ``truncated=False``, ``scan_stopped=False`` and ``cursor=None``. Only explicit
    ``awaiting_review`` or ``approved_queued`` with zero receipt matches and
    null receipt/status/outcome proves pending; a missing receipt or unknown
    state is unsupported. ``published``
    requires exactly one matching receipt for the configured branch, snapshot
    and digest (receipt fields include ``publication_id``, ``branch``,
    ``published_sha`` and ``code_digest``, with optional ``snapshot_id``), plus
    a status object with exactly ``branch``, ``sha``, the complete-view fields
    and ``checks``, with one exact row per
    check; terminal success/failure is due and a complete set of nonterminal
    rows is pending. Exact refusal/supersession is due only with a host-recorded
    outcome bound to this item revision, holder, wait digest, snapshot and code
    digest. A host outcome is represented by null ``publication_state``, zero
    receipts, null receipt/status and the exact host outcome record with the
    ``publication_result`` fields
    ``kind``, ``trust``, ``work_item``, ``rev``, ``holder``, snapshot/digest,
    wait digest, source-record id/digest, payload, and ``observed_at``. Its
    payload is either a nonblank ``refused`` reason or a ``superseded`` exact
    replacement snapshot/digest; the trusted observer must validate the host
    record and its descendant relation before returning it. Any missing,
    ambiguous, malformed, incomplete, mismatched, or unavailable evidence is
    unsupported, never inferred pending or due. The
    When ``ci_wait_descendants`` is false the exact-only contract above is
    preserved and any descendant section is rejected: descendant evidence never
    makes a waiter due or pending. When ``ci_wait_descendants`` is true the
    ``descendants`` section is a bounded, preparation-only strict-descendant
    observation from the same trusted, authorized, non-consuming observer, with
    no VCS/network call, dispatch, status mutation, acknowledgement, or cutover.
    It binds ``work_item``/``rev``/``holder`` to the current candidate,
    ``snapshot_id``/``code_digest``/``branch`` to the original wait, the
    canonical ``wait_digest``, and ``ci_wait_descendants=true``, and it
    explicitly reports its own ``complete``/``truncated``/``scan_stopped``/
    ``cursor`` coverage plus a strictly increasing snapshot id ordered
    ``candidates`` list (history order is never ancestry). Each candidate
    carries exactly ``snapshot`` (``{id, code_digest}`` strictly different from
    the original snapshot), a strictly positive ``ancestry_distance``, an
    ``ancestry_proof`` 64-hex digest from the observer's proof of the exact
    original-to-descendant relation (history order is never ancestry), an exact
    unique receipt count ``receipt_matches=1`` with that descendant
    snapshot/digest and the configured branch (``publication`` fields
    ``publication_id``/``branch``/``published_sha``/``code_digest`` with
    mandatory ``snapshot_id`` equal to the candidate snapshot id), and a
    complete ``status`` object with exactly
    ``branch``/``sha``/complete-view fields/``checks`` at the receipt SHA.
    Every binding and every check row is validated with the same
    ``mizu.ci_waits`` terminal semantics; duplicates, out-of-order ids,
    wrong-SHA rows, or any missing, ambiguous, malformed, incomplete,
    mismatched, unavailable, over-budget, or missing-bound descendant evidence
    is unsupported, with ``len(candidates)`` enforced against
    ``publication_ci_descendant_budget`` before any candidate is assessed. A
    verified exact terminal result is independently sufficient due even when
    descendant coverage is absent, invalid, or over-budget, and a fully verified
    strict-descendant
    terminal candidate is due even when the exact pin's state/status is
    unknown, provided the descendant section's own bindings, proof, receipt,
    and checks validate. Exact pending alone is never pending
    when descendants are enabled: pending additionally requires the complete
    descendant view to prove no terminal candidate (a complete empty view or
    all complete nonterminal candidate views); missing or incomplete descendant
    data never justifies pending. In particular an exact
    ``approved_queued`` pin with missing descendant coverage is unsupported,
    not pending. The
    ``publication_ci`` slice spends no other wait budget and performs no queue
    replay. The observer bounds its own receipt/status scans and must honor the
    explicit positive ``publication_ci_descendant_budget`` while enumerating
    descendants. The projection also rejects a returned candidate list larger
    than that bound before validating individual rows. The separate explicit
    ``publication_ci_budget`` bounds calls, one per valid visible candidate.
    Each
    candidate is looked up at most once per invocation, with candidate ordering
    preserved and pagination/capacity unchanged. The read is synchronous,
    with no durable request or cancellation state; retrying starts a new exact
    observation and may see newer state. An exception or incomplete response is
    unsupported. Role-visible blocked or held-doing work with a validated
    ``proposal_merged`` wait has a separate preparation-only observation, with
    no VCS call, proposal mutation, or message delivery. Its exact stored form is
    ``kind``, ``publication_id``, ``proposal_id``, pinned ``head``/``base``
    endpoints, and optional validated ``smoke_refs``. The injected trusted,
    authorized, non-consuming ``proposal_merged_status_lookup`` receives the
    item id/revision/holder, SHA-256 digest of the normalized wait, publication
    and proposal ids, and endpoint pins. A response binds those fields plus a
    fact-derived ``observation_id`` to a complete exact proposal observation;
    it must revalidate the current stored item and immutable publication receipt,
    and read the current complete poll inventory and proposal observation without
    delivery. It must carry ``complete=True``, ``truncated=False``,
    ``scan_stopped=False`` and ``cursor=None``, with the same proposal id and
    endpoints. ``merge_record=None`` is valid only when
    ``proposal_waits.evidence`` reports clean absence; corrupt or unavailable
    evidence is unsupported, not absence. Explicit ``open``/``closed`` state
    with that clean absence proves pending; a ``merged``
    state is due only with the current revision's exact ``proposal_waits.evidence``
    host envelope, writer ``host.vcs``, exact item/revision/holder/wait payload,
    and matching canonical ``record_digest``. The payload's
    ``trust=external-untrusted`` remains visible; the projection validates the
    host-record envelope but does not upgrade the underlying VCS claim. Missing,
    incomplete, ambiguous, corrupt, mismatched, or unavailable observations are
    unsupported, never inferred pending or due. Acknowledgement records settle
    delivery only, so they do not erase the current merge fact; this projection
    neither delivers nor acknowledges. The explicit ``proposal_merged_budget``
    bounds calls independently, one per valid visible candidate, in the same
    deterministic ordering; each candidate is observed at most once per call.
    Other unimplemented wait kinds stay unsupported, never promoted from missing
    evidence. For ``done``
    targets, replay validates the recorded terminal structure and
    proof-bundle format, not retained snapshot acceptance or CI; the dedicated
    store remains authoritative. No resolution planner output is
    readiness authority, and no ``reopen``/``manual`` transition is performed
    here; returned rows preserve the currently recorded status.

    ``coverage_complete`` describes only handling of candidates in the supplied
    validated catalog; ``source_coverage_proved`` is always false because that
    catalog is advisory and does not establish a complete source inventory.
    ``total`` counts only proven eligible rows after role and capacity filters.
    ``overflow_count`` and ``truncated`` describe pagination within that proven
    subset, starting after ``cursor``; if coverage is incomplete, an exhausted
    cursor does not mean every supplied candidate was counted. Raising
    ``replay_budget``, ``outside_fact_budget``, ``ci_budget``,
    ``publication_ci_budget`` or ``proposal_merged_budget`` on a later call can
    evaluate more lower-priority waits of those kinds. Raising
    ``publication_ci_descendant_budget`` allows more descendant candidates per
    observation; missing or invalid evidence remains unsupported regardless of
    budget. ``deadline`` waits never require a budget
    or configuration: a later call with a valid ``current_time`` re-evaluates
    them without extra budget.

    Extra proof work is bounded by the explicit caller-supplied ``replay_budget``:
    one unit per relevant object-wait candidate. When relevant candidates are
    present the budget must be an explicit positive integer (no environment
    default); it is consumed in the same ordering key as returned rows,
    independent of catalog enumeration. The key is status, normalized
    UTC-microsecond creation time, then item id; legacy candidates without a
    timestamp follow timestamped candidates of the same status and use item id.
    After exhaustion the lower-priority relevant waits are unsupported while
    known no-wait results are kept. Invisible items never consume budget or
    queries, and the legacy timestamp fallback is reported rather than hidden.
    ``code_change`` candidates never consume budget or queue queries: they are
    decided only by the exact ``current_snapshot_id`` binding above, and no
    snapshot lookup runs when no role-visible blocked or held-doing
    ``code_change`` waiter exists. ``deadline`` candidates likewise never
    consume budget or queue queries: they are decided only by the explicit
    ``current_time`` instant above, and no wall-clock, time, or environment
    read ever supplies it. Extra outside-fact observation work is
    bounded separately by the explicit caller-supplied ``outside_fact_budget``:
    one unit per supported-queue observation attempt, consumed in the same
    ordering key as returned rows, independent of catalog enumeration and of
    ``replay_budget``. When supported outside-fact candidates are present the
    budget must be an explicit positive integer (no environment default); after
    exhaustion the lower-priority relevant outside-fact waits are unsupported
    while known no-wait results are kept. Unsupported or unconfigured queue
    declarations (a queue lacking the required ``body`` string, digest field,
    or ``outside_fact_digest`` index) perform no queue query and spend no
    budget, but still leave coverage incomplete. When the supplied declaration
    mapping shows no supported waiter, no budget or queue query is required;
    a missing mapping remains invalid configuration for a syntactically valid
    outside-fact waiter. Invisible items never consume outside-fact budget or
    queries. Missing, malformed, or unavailable
    outside-fact evidence stays unsupported regardless of budget. Missing or
    invalid required budget/configuration raises ``ConversionError``; it never
    implies that a waiter is pending. ``outside_fact_budget`` never pays for
    object-wait replay (nor does
    ``replay_budget`` pay for outside-fact queries). Extra exact CI status work
    is bounded separately by the explicit caller-supplied ``ci_budget``: one
    unit per visible valid ``ci`` candidate, consumed in the same ordering key
    as returned rows, independent of catalog enumeration and of the other
    budgets. When relevant ``ci`` candidates are present the budget must be an
    explicit positive integer (no environment default) and ``ci_status_lookup``
    must be callable; after exhaustion the lower-priority ``ci`` waits are
    unsupported while known no-wait results are kept. Invisible items never
    consume ``ci_budget`` or status lookups, and no status lookup runs when no
    role-visible blocked or held-doing ``ci`` waiter exists. Missing, malformed,
    or unavailable ``ci`` evidence stays unsupported regardless of budget. No
    budget pays for another kind's work: ``ci_budget`` never pays for
    object-wait replay or outside-fact queries, and neither ``replay_budget``
    nor ``outside_fact_budget`` pays for CI status lookups. This is advisory migration
    evidence, not a runtime or authority switch. Exact snapshot/publication/status
    work is separately bounded by the explicit positive ``publication_ci_budget``,
    one unit per visible valid waiter, and requires a callable lookup plus a
    configured valid ``publication_ci_branch`` and an explicit strict-boolean
    ``ci_wait_descendants`` policy carried in the exact lookup request. When
    ``ci_wait_descendants`` is true it additionally requires an explicit
    positive ``publication_ci_descendant_budget`` carried in the same request
    to bound ``len(descendants.candidates)`` per observation. It uses the same
    deterministic
    ordering as output; lower-priority waiters are unsupported after exhaustion,
    while invisible rows spend no budget or lookup. Proposal-merge status reads
    are bounded independently by positive ``proposal_merged_budget`` and a
    callable exact lookup, one call per visible valid waiter. No budget pays for
    another wait kind. The catalog, exact queue replays, and injected external observations
    are not one atomic snapshot; concurrent changes can stale a result, so rerun
    before any separate action. The projection is pure: no writes, reconciliation, status
    changes, delivery, acknowledgement, wake or runtime wiring, and
    ``runtime_parity`` remains false.
    """
    if (not isinstance(catalog, dict) or "item_filter" not in catalog
            or catalog["item_filter"] is not None):
        raise ConversionError("ready-work projection requires a global unfiltered catalog")
    if (catalog.get("coverage_incomplete") is not False
            or catalog.get("incomplete") != []
            or not isinstance(catalog.get("active"), list)
            or not isinstance(catalog.get("stale"), list)
            or len(catalog["active"]) > MAX_ACTIVE):
        raise ConversionError("ready-work projection requires complete catalog coverage")
    if not isinstance(role, str) or _ROLE.fullmatch(role) is None:
        raise ConversionError("invalid ready-work role principal")
    if type(capacity_limit) is not int or not 1 <= capacity_limit <= MAX_PAGE_ROWS:
        raise ConversionError("invalid ready-work capacity limit")
    if type(limit) is not int or not 1 <= limit <= MAX_PAGE_ROWS:
        raise ConversionError("invalid ready-work page size")
    if queue_query is not None and not callable(queue_query):
        raise ConversionError("invalid ready-work queue query")
    if schema is not None and not isinstance(schema, dict):
        raise ConversionError("invalid ready-work schema")
    if snapshot_lookup is not None and not callable(snapshot_lookup):
        raise ConversionError("invalid ready-work snapshot lookup")
    if message_lookup is not None and not callable(message_lookup):
        raise ConversionError("invalid ready-work message lookup")
    if replay_budget is not None and type(replay_budget) is not int:
        raise ConversionError("invalid ready-work replay budget")
    if replay_budget is not None and replay_budget < 0:
        raise ConversionError("invalid ready-work replay budget")
    if queue_declarations is not None and not isinstance(queue_declarations, Mapping):
        raise ConversionError("invalid ready-work queue declarations")
    if outside_fact_budget is not None and type(outside_fact_budget) is not int:
        raise ConversionError("invalid ready-work outside-fact budget")
    if outside_fact_budget is not None and outside_fact_budget < 0:
        raise ConversionError("invalid ready-work outside-fact budget")
    if ci_status_lookup is not None and not callable(ci_status_lookup):
        raise ConversionError("invalid ready-work ci status lookup")
    if ci_budget is not None and type(ci_budget) is not int:
        raise ConversionError("invalid ready-work ci budget")
    if ci_budget is not None and ci_budget < 0:
        raise ConversionError("invalid ready-work ci budget")
    if (publication_ci_status_lookup is not None
            and not callable(publication_ci_status_lookup)):
        raise ConversionError("invalid ready-work publication_ci status lookup")
    if publication_ci_budget is not None and type(publication_ci_budget) is not int:
        raise ConversionError("invalid ready-work publication_ci budget")
    if publication_ci_budget is not None and publication_ci_budget < 0:
        raise ConversionError("invalid ready-work publication_ci budget")
    if (proposal_merged_status_lookup is not None
            and not callable(proposal_merged_status_lookup)):
        raise ConversionError("invalid ready-work proposal_merged status lookup")
    if proposal_merged_budget is not None and type(proposal_merged_budget) is not int:
        raise ConversionError("invalid ready-work proposal_merged budget")
    if proposal_merged_budget is not None and proposal_merged_budget < 0:
        raise ConversionError("invalid ready-work proposal_merged budget")
    if (publication_ci_branch is not None
            and not isinstance(publication_ci_branch, str)):
        raise ConversionError("invalid ready-work publication_ci branch policy")
    if ci_wait_descendants is not None and type(ci_wait_descendants) is not bool:
        raise ConversionError("invalid ready-work publication_ci descendants policy")
    if (publication_ci_descendant_budget is not None
            and type(publication_ci_descendant_budget) is not int):
        raise ConversionError("invalid ready-work publication_ci descendant budget")
    if (publication_ci_descendant_budget is not None
            and publication_ci_descendant_budget < 0):
        raise ConversionError("invalid ready-work publication_ci descendant budget")
    try:
        current_moment = (timestamp(current_time, "ready-work current_time")
                          if current_time is not None else None)
    except ConversionError:
        current_moment = None
    after = _cursor_key(cursor)
    doing_in_use = sum(
        isinstance(entry, dict) and isinstance(entry.get("view"), dict)
        and entry["view"].get("status") == "doing"
        and entry["view"].get("holder") == role
        for entry in catalog["active"])
    parsed = []
    seen_items, seen_candidates = set(), set()
    for entry in catalog["active"]:
        view, row, key = _row(entry)
        item_id, candidate_id = row["id"], entry["id"]
        if item_id in seen_items:
            raise ConversionError("duplicate ready-work item")
        if candidate_id in seen_candidates:
            raise ConversionError("duplicate ready-work catalog candidate")
        seen_items.add(item_id)
        seen_candidates.add(candidate_id)
        parsed.append((view, row, key))
    def _visible(status, holder):
        if status == "open":
            return holder in (None, role)
        if status == "doing":
            return holder == role
        return holder in (None, role)
    has_relevant = False
    has_code_change = False
    has_outside_fact = False
    has_deadline = False
    has_ci = False
    has_publication_ci = False
    has_proposal_merged = False
    validated_outside_waits = {}
    validated_ci_waits = {}
    validated_publication_ci_waits = {}
    validated_proposal_merged_waits = {}
    for view, row, key in parsed:
        status, holder = row["status"], row["holder"]
        if not _visible(status, holder):
            continue
        if status != "blocked" and view.get("wait") is None:
            continue
        wait_value = view.get("wait")
        if isinstance(wait_value, dict) and wait_value.get("kind") == "deadline":
            if status in ("blocked", "doing"):
                has_deadline = True
            continue
        if isinstance(wait_value, dict) and wait_value.get("kind") == "outside_fact":
            if status in ("blocked", "doing"):
                try:
                    validated_wait = validate_stored_wait(wait_value)
                except Exception:
                    continue
                if validated_wait != wait_value:
                    continue
                try:
                    queue, _ = _wait_observation(validated_wait)
                except Exception:
                    continue
                if (isinstance(queue_declarations, Mapping)
                        and not outside_fact_queue_supported(queue_declarations, queue)):
                    continue
                has_outside_fact = True
                validated_outside_waits[row["id"]] = validated_wait
            continue
        if isinstance(wait_value, dict) and wait_value.get("kind") == "code_change":
            if status in ("blocked", "doing"):
                has_code_change = True
            continue
        if isinstance(wait_value, dict) and wait_value.get("kind") == "ci":
            if status in ("blocked", "doing"):
                try:
                    validated_ci = _validate_ci_wait(wait_value)
                except Exception:
                    continue
                if validated_ci != wait_value:
                    continue
                has_ci = True
                validated_ci_waits[row["id"]] = validated_ci
            continue
        if isinstance(wait_value, dict) and wait_value.get("kind") == "publication_ci":
            if status in ("blocked", "doing"):
                try:
                    validated_wait = _validate_publication_ci_wait(wait_value)
                except Exception:
                    continue
                if validated_wait != wait_value:
                    continue
                has_publication_ci = True
                validated_publication_ci_waits[row["id"]] = validated_wait
            continue
        if isinstance(wait_value, dict) and wait_value.get("kind") == "proposal_merged":
            if status in ("blocked", "doing") and holder == role:
                try:
                    validated_wait = _validate_proposal_merged_wait(wait_value)
                except Exception:
                    continue
                if validated_wait != wait_value:
                    continue
                has_proposal_merged = True
                validated_proposal_merged_waits[row["id"]] = validated_wait
            continue
        try:
            target = object_wait_target(view.get("wait"))
        except ConversionError:
            continue
        if target is not None:
            has_relevant = True
    if has_relevant:
        if replay_budget is None or type(replay_budget) is not int or replay_budget < 1:
            raise ConversionError("ready-work object waits require a positive replay budget")
        if queue_query is None or not callable(queue_query):
            raise ConversionError("ready-work object waits require a queue query")
        if not isinstance(schema, dict):
            raise ConversionError("ready-work object waits require a declared schema")
    if has_outside_fact:
        if (outside_fact_budget is None or type(outside_fact_budget) is not int
                or outside_fact_budget < 1):
            raise ConversionError("ready-work outside-fact waits require a positive outside-fact budget")
        if queue_query is None or not callable(queue_query):
            raise ConversionError("ready-work outside-fact waits require a queue query")
        if not isinstance(queue_declarations, Mapping):
            raise ConversionError("ready-work outside-fact waits require queue declarations")
    if has_ci:
        if ci_budget is None or type(ci_budget) is not int or ci_budget < 1:
            raise ConversionError("ready-work ci waits require a positive ci budget")
        if ci_status_lookup is None or not callable(ci_status_lookup):
            raise ConversionError("ready-work ci waits require a ci status lookup")
    if has_publication_ci:
        if (publication_ci_budget is None or type(publication_ci_budget) is not int
                or publication_ci_budget < 1):
            raise ConversionError("ready-work publication_ci waits require a positive budget")
        if (publication_ci_status_lookup is None
                or not callable(publication_ci_status_lookup)):
            raise ConversionError("ready-work publication_ci waits require a status lookup")
        if publication_ci_branch is None:
            raise ConversionError("ready-work publication_ci waits require a branch policy")
        if type(ci_wait_descendants) is not bool:
            raise ConversionError(
                "ready-work publication_ci waits require an explicit ci_wait_descendants policy")
        if ci_wait_descendants is True and (
                publication_ci_descendant_budget is None
                or type(publication_ci_descendant_budget) is not int
                or publication_ci_descendant_budget < 1):
            raise ConversionError(
                "ready-work publication_ci waits require a positive descendant budget")
        try:
            from mizu import vcs
            vcs.check_branch(publication_ci_branch)
        except Exception as exc:
            raise ConversionError("invalid ready-work publication_ci branch policy") from exc
    if has_proposal_merged:
        if (proposal_merged_budget is None or type(proposal_merged_budget) is not int
                or proposal_merged_budget < 1):
            raise ConversionError("ready-work proposal_merged waits require a positive budget")
        if (proposal_merged_status_lookup is None
                or not callable(proposal_merged_status_lookup)):
            raise ConversionError("ready-work proposal_merged waits require a status lookup")
    if (has_relevant or has_code_change or has_outside_fact or has_deadline
            or has_ci or has_publication_ci or has_proposal_merged):
        parsed.sort(key=lambda candidate: candidate[2])
    read_item = exact_work_reader(queue_query) if has_relevant else None
    remaining = replay_budget if replay_budget is not None else 0
    remaining_outside = outside_fact_budget if outside_fact_budget is not None else 0
    remaining_ci = ci_budget if ci_budget is not None else 0
    remaining_publication_ci = (publication_ci_budget
                                if publication_ci_budget is not None else 0)
    remaining_proposal_merged = (proposal_merged_budget
                                  if proposal_merged_budget is not None else 0)
    unsupported = total = eligible = ordering_fallback_count = 0
    selected = []
    snapshot_lookup_attempted = False
    snapshot_code_digest = None

    def select(row, key):
        nonlocal total, eligible, ordering_fallback_count
        if row["status"] == "open" and doing_in_use >= capacity_limit:
            return
        total += 1
        if row["ordering_fallback"]:
            ordering_fallback_count += 1
        if after is not None and key <= after:
            return
        eligible += 1
        candidate = (_ReverseKey(key), key, row)
        if len(selected) < limit:
            heapq.heappush(selected, candidate)
        elif key < selected[0][1]:
            heapq.heapreplace(selected, candidate)

    for view, row, key in parsed:
        status, holder = row["status"], row["holder"]
        visible = _visible(status, holder)
        if not visible:
            continue
        wait = view.get("wait")
        is_wait_bearing = (status == "blocked" or wait is not None)
        if not is_wait_bearing:
            select(row, key)
            continue
        if isinstance(wait, dict) and wait.get("kind") == "deadline":
            try:
                validated_wait = validate_stored_wait(wait)
            except Exception:
                unsupported += 1
                continue
            if validated_wait != wait:
                unsupported += 1
                continue
            if current_moment is None:
                unsupported += 1
                continue
            try:
                due_at = timestamp(validated_wait["at"], "ready-work deadline wait")
            except ConversionError:
                unsupported += 1
                continue
            if current_moment >= due_at:
                due_row = dict(row)
                due_row["wait"] = wait
                select(due_row, key)
            continue
        if isinstance(wait, dict) and wait.get("kind") == "code_change":
            try:
                validated_wait = validate_stored_wait(wait)
            except Exception:
                unsupported += 1
                continue
            if validated_wait != wait:
                unsupported += 1
                continue
            baseline = validated_wait["digest"]
            if not _is_digest(baseline) or not _is_digest(current_snapshot_id):
                unsupported += 1
                continue
            if snapshot_lookup is None or not callable(snapshot_lookup):
                unsupported += 1
                continue
            if not snapshot_lookup_attempted:
                snapshot_lookup_attempted = True
                try:
                    binding = snapshot_lookup(current_snapshot_id)
                except Exception:
                    binding = None
                if (isinstance(binding, dict)
                        and binding.get("id") == current_snapshot_id
                        and _is_digest(binding.get("code_digest"))):
                    snapshot_code_digest = binding["code_digest"]
            if snapshot_code_digest is None:
                unsupported += 1
                continue
            if snapshot_code_digest == baseline:
                continue
            due_row = dict(row)
            due_row["wait"] = wait
            select(due_row, key)
            continue
        if isinstance(wait, dict) and wait.get("kind") == "outside_fact":
            validated_wait = validated_outside_waits.get(row["id"])
            if validated_wait is None:
                unsupported += 1
                continue
            if remaining_outside < 1:
                unsupported += 1
                continue
            try:
                observation = observe_outside_fact_wait(
                    queue_query, validated_wait, queue_declarations)
            except ConversionError:
                # A supported-queue observation was attempted; charge the unit
                # so the failure cannot be retried for free.
                remaining_outside -= 1
                unsupported += 1
                continue
            except Exception:
                # Unreadable observation evidence never promotes a waiter; keep known rows.
                # A supported-queue observation was attempted; charge the unit.
                remaining_outside -= 1
                unsupported += 1
                continue
            if (isinstance(observation, dict)
                    and observation.get("status") == "unknown"
                    and observation.get("reason") == "unsupported_queue"):
                # Unsupported declarations perform no queue query; spend no budget.
                unsupported += 1
                continue
            # A supported-queue observation was attempted; charge the one unit.
            remaining_outside -= 1
            if (not isinstance(observation, dict)
                    or observation.get("status") != "due"
                    or observation.get("reason") != "single_due_match"):
                unsupported += 1
                continue
            candidate = observation.get("candidate")
            if not isinstance(candidate, str) or MESSAGE_ID.fullmatch(candidate) is None:
                unsupported += 1
                continue
            due_row = dict(row)
            due_row["wait"] = wait
            select(due_row, key)
            continue
        if isinstance(wait, dict) and wait.get("kind") == "ci":
            validated_wait = validated_ci_waits.get(row["id"])
            if validated_wait is None:
                unsupported += 1
                continue
            if remaining_ci < 1:
                unsupported += 1
                continue
            remaining_ci -= 1
            try:
                evidence = ci_status_lookup(validated_wait["publication_id"])
            except Exception:
                # Unreadable status evidence never promotes a waiter; keep known rows.
                unsupported += 1
                continue
            verdict = _ci_verdict(validated_wait, evidence)
            if verdict == "due":
                due_row = dict(row)
                due_row["wait"] = wait
                select(due_row, key)
                continue
            if verdict == "pending":
                continue
            unsupported += 1
            continue
        if isinstance(wait, dict) and wait.get("kind") == "publication_ci":
            validated_wait = validated_publication_ci_waits.get(row["id"])
            if validated_wait is None:
                unsupported += 1
                continue
            if validated_wait["branch"] != publication_ci_branch:
                unsupported += 1
                continue
            if remaining_publication_ci < 1:
                unsupported += 1
                continue
            remaining_publication_ci -= 1
            request = {"snapshot_id": validated_wait["snapshot_id"],
                       "code_digest": validated_wait["code_digest"],
                       "branch": validated_wait["branch"], "work_item": row["id"],
                       "rev": row["rev"], "holder": row["holder"],
                       "wait_digest": hashlib.sha256(canonical(validated_wait)).hexdigest(),
                       "ci_wait_descendants": ci_wait_descendants}
            if ci_wait_descendants is True:
                request["publication_ci_descendant_budget"] = (
                    publication_ci_descendant_budget)
            try:
                evidence = publication_ci_status_lookup(request)
            except Exception:
                unsupported += 1
                continue
            verdict = _publication_ci_verdict(
                validated_wait, row, evidence,
                ci_wait_descendants=ci_wait_descendants,
                descendant_budget=publication_ci_descendant_budget)
            if verdict == "due":
                due_row = dict(row)
                due_row["wait"] = wait
                select(due_row, key)
                continue
            if verdict == "pending":
                continue
            unsupported += 1
            continue
        if isinstance(wait, dict) and wait.get("kind") == "proposal_merged":
            validated_wait = validated_proposal_merged_waits.get(row["id"])
            if validated_wait is None:
                unsupported += 1
                continue
            if remaining_proposal_merged < 1:
                unsupported += 1
                continue
            remaining_proposal_merged -= 1
            request = {"work_item": row["id"], "rev": row["rev"],
                       "holder": row["holder"],
                       "wait_digest": hashlib.sha256(canonical(validated_wait)).hexdigest(),
                       "publication_id": validated_wait["publication_id"],
                       "proposal_id": validated_wait["proposal_id"],
                       "head": validated_wait["head"], "base": validated_wait["base"]}
            try:
                evidence = proposal_merged_status_lookup(request)
            except Exception:
                unsupported += 1
                continue
            verdict = _proposal_merged_verdict(validated_wait, row, evidence)
            if verdict == "due":
                due_row = dict(row)
                due_row["wait"] = wait
                select(due_row, key)
                continue
            if verdict == "pending":
                continue
            unsupported += 1
            continue
        try:
            target = object_wait_target(wait)
        except ConversionError:
            unsupported += 1
            continue
        if target is None:
            unsupported += 1
            continue
        if remaining < 1:
            unsupported += 1
            continue
        remaining -= 1
        try:
            waiter_thread = work_view.project_thread(
                read_item, row["id"], schema,
                snapshot_lookup=snapshot_lookup, message_lookup=message_lookup)
            if waiter_thread is None:
                unsupported += 1
                continue
            waiter_view = waiter_thread.get("item")
            if (not isinstance(waiter_view, dict) or waiter_view.get("item") != row["id"]
                    or waiter_view.get("status") != status
                    or waiter_view.get("rev") != row["rev"]
                    or waiter_view.get("title") != row["title"]
                    or waiter_view.get("holder") != holder
                    or waiter_view.get("origin") != view.get("origin")
                    or waiter_view.get("created_at") != view.get("created_at")
                    or waiter_view.get("wait") != wait
                    or waiter_view.get("wait_resolution") != view.get("wait_resolution")):
                unsupported += 1
                continue
            try:
                replay_target = object_wait_target(waiter_view.get("wait"))
            except ConversionError:
                unsupported += 1
                continue
            if replay_target != target:
                unsupported += 1
                continue
            target_thread = work_view.project_thread(
                read_item, target, schema,
                snapshot_lookup=snapshot_lookup, message_lookup=message_lookup)
            if target_thread is None:
                unsupported += 1
                continue
            target_view = target_thread.get("item")
            if not isinstance(target_view, dict) or target_view.get("item") != target:
                unsupported += 1
                continue
            target_status = target_view.get("status")
            if target_status in work_view.TERMINAL:
                due_row = dict(row)
                due_row["wait"] = wait
                select(due_row, key)
                continue
            if isinstance(target_status, str) and target_status in work_view.STATUS_STATES:
                continue
            unsupported += 1
            continue
        except ConversionError:
            unsupported += 1
            continue
        except Exception:
            # Unreadable replay evidence never promotes a waiter; keep known rows.
            unsupported += 1
            continue
    ordered = sorted(selected, key=lambda value: value[1])
    rows = [value[2] for value in ordered]
    overflow = max(0, eligible - len(rows))
    truncated = overflow > 0
    next_cursor = _cursor_token(rows[-1]) if truncated and rows else None
    fallback = ordering_fallback_count > 0
    return {"items": rows, "total": total, "cursor": cursor,
            "next_cursor": next_cursor, "overflow_count": overflow,
            "truncated": truncated, "coverage_complete": unsupported == 0,
            "source_coverage_proved": False,
            "unsupported_count": unsupported, "capacity_in_use": doing_in_use,
            "capacity_limit": capacity_limit,
            "ordering_basis": ("status_created_at_item_id_legacy_id_fallback_v1"
                               if fallback else "status_created_at_item_id_v1"),
            "ordering_fallback_count": ordering_fallback_count,
            "ordering_complete": not fallback, "runtime_parity": False}
