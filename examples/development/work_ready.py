"""Conservative, pre-cutover queue projection of role-ready work candidates."""
from __future__ import annotations

from collections.abc import Mapping
import datetime as dt
import hashlib
import heapq
import re

from convert_work import (
    DIGEST,
    MAX_REVISIONS,
    MAX_TITLE,
    ROLE,
    ConversionError,
    ITEM_ID,
    MESSAGE_ID,
    canonical,
    origin_field,
    timestamp,
)
from work_wait_shapes import (
    validate_code_change_wait,
    validate_deadline_wait,
    validate_outside_fact_wait,
)
from work_object_waits import current_object_target, exact_work_reader, object_wait_target
from work_outside_fact_liveness import (
    _wait_observation,
    observe_outside_fact_wait,
    outside_fact_queue_supported,
)
import work_view

MAX_PAGE_ROWS = 100
MAX_CURSOR_CHARS = 132
MAX_ACTIVE = 2 * work_view.MAX_PAGES * work_view.MAX_ROWS  # candidates and activations
STATUS_ORDER = {"doing": 0, "blocked": 1, "open": 2}
_CURSOR_TIME = re.compile(r"-?(?:0|[1-9][0-9]{0,17})\Z")
_DIGEST = DIGEST
_HOST_RECORD = re.compile("host/[a-z][a-z0-9_-]{0,62}/" + DIGEST.pattern)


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


def proposal_request(row, wait):
    return dict(work_item=row["id"], rev=row["rev"], holder=row["holder"],
                wait_digest=hashlib.sha256(canonical(wait)).hexdigest(),
                **{key: wait[key] for key in ("publication_id", "proposal_id", "head", "base")})


def _proposal_merged_verdict(wait, row, evidence, *, local_report, event=None):
    """Require complete host facts plus exact native evidence or a rehearsal reference."""
    fields = {"work_item", "rev", "holder", "wait_digest", "observation_id",
              "proposal", "merge_record", "complete", "truncated", "scan_stopped", "cursor"}
    if local_report and isinstance(evidence, dict) and "merge_ref" in evidence:
        fields.add("merge_ref")
        if (not isinstance(event, str) or not MESSAGE_ID.fullmatch(event)
                or evidence["merge_ref"] != dict(wait_event=event, wait_digest=evidence.get("wait_digest"),
                                                 observation_id=evidence.get("observation_id"))):
            return None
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
    if "merge_ref" in evidence and record is None:
        return "due" if state == "merged" else None
    if state in {"open", "closed"}:
        return "pending" if record is None else None
    if (state != "merged" or not isinstance(record, dict)
            or set(record) != {"envelope", "record_digest"}):
        return None
    envelope, record_digest = record["envelope"], record["record_digest"]
    if not isinstance(envelope, dict) or set(envelope) != {
            "schema", "id", "kind", "created_at", "writer", "subject", "payload"}:
        return None
    # Native host records use role names, not queue principals. Never rewrite
    # the envelope or digest supplied by the installed reader.
    holder = row["holder"].removeprefix("role:") if local_report else row["holder"]
    expected_subject = {"work_item": row["id"], "rev": row["rev"], "holder": holder}
    expected_payload = {**expected_subject, "kind": "proposal_merged",
                        "trust": "external-untrusted", "wait": wait, "state": "merged"}
    if (type(envelope.get("schema")) is not int or envelope["schema"] != 1
            or envelope.get("id") != f"proposal-wait:{row['id']}:{row['rev']}"
            or envelope.get("kind") != "proposal.wait"
            or envelope.get("writer") != "host.vcs"
            or envelope.get("subject") != expected_subject
            or envelope.get("payload") != expected_payload
            or type(envelope["payload"]["rev"]) is not int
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


def _cursor_key(cursor, role):
    if cursor is None:
        return None
    if not isinstance(cursor, str) or len(cursor) > MAX_CURSOR_CHARS:
        raise ConversionError("invalid ready-work cursor")
    parts = cursor.split("|")
    role_digest = hashlib.sha256(role.encode("utf-8")).hexdigest()
    if (len(parts) != 5 or parts[0] != "wr3"
            or not _is_digest(parts[1]) or parts[1] != role_digest
            or parts[2] not in STATUS_ORDER or not ITEM_ID.fullmatch(parts[4])):
        raise ConversionError("invalid ready-work cursor or role binding")
    if parts[3] == "-":
        instant_rank, instant = 1, 0
    elif _CURSOR_TIME.fullmatch(parts[3]):
        instant_rank, instant = 0, int(parts[3])
    else:
        raise ConversionError("invalid ready-work cursor")
    return STATUS_ORDER[parts[2]], instant_rank, instant, int(parts[4][3:], 16)


def _role_principal(value):
    prefix = "role:"
    return (isinstance(value, str) and value.startswith(prefix)
            and ROLE.fullmatch(value[len(prefix):]) is not None)


def _principal(value):
    return value is None or _role_principal(value)


def _origin(value):
    try:
        origin_field(value)
    except ConversionError:
        return False
    return True


def occupies_slot(view, role):
    """Count a held doing wait, but not a blocked item retaining its holder."""
    if view["status"] != "doing":
        return False
    if not _role_principal(view.get("holder")):
        raise ConversionError("doing work has no holder")
    return view["holder"] == role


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
            or type(view.get("rev")) is not int or not 1 <= view["rev"] <= MAX_REVISIONS
            or not isinstance(view.get("title"), str) or not 1 <= len(view["title"]) <= MAX_TITLE
            or not view["title"].strip() or "\x00" in view["title"]
            or not _principal(view.get("holder")) or not _origin(view.get("origin"))):
        raise ConversionError("invalid ready-work item view")
    wait = view.get("wait")
    if wait is not None and (view["status"] not in {"blocked", "doing"}
                             or not isinstance(wait, dict)
                             or not isinstance(wait.get("kind"), str)):
        raise ConversionError("invalid ready-work wait")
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


def _cursor_token(row, role):
    instant = "-" if "created_at" not in row else str(_timestamp_order(row["created_at"]))
    role_digest = hashlib.sha256(role.encode("utf-8")).hexdigest()
    return f"wr3|{role_digest}|{row['status']}|{instant}|{row['id']}"


def project_ready(catalog: dict, *, role: str, capacity_limit: int,
                  limit: int = 25, cursor: str | None = None,
                  queue_query=None, schema: dict | None = None,
                  snapshot_lookup=None, message_lookup=None,
                  replay_budget: int | None = None,
                  object_wait_chain_limit: int | None = None,
                  current_snapshot_id: str | None = None,
                  writer_roles: set[str] | frozenset[str] | None = None,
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
                  proposal_merged_budget: int | None = None,
                  local_ci_due=None, local_report: bool = False) -> dict:
    """Project ready candidates with bounded, preparation-only wait evidence slices.

    ``local_report`` is for the installed driver: collect the entire bounded
    selection, unknown waiter IDs and half-open deadline interval for
    caller-side paging; never consult
    remote evidence providers. Both CI kinds share ci_budget for attempts
    against local_ci_due(row, wait, event), a trusted exact terminal reader.

    Self-referential ``object_resolved`` waits are unsupported without replay;
    registration forbids the self-dependency and an exact lookup of the waiter
    itself cannot establish a pending condition. Longer
    ``object_resolved`` work-item chains are followed exactly: only current
    ``blocked`` and held ``doing`` object waits contribute edges. Each target is
    replayed once through the same exact non-consuming reader, and readiness
    waits for the immediate subject itself to become terminal. Only the direct
    terminal ``done``/``dropped`` target is due; further hops only validate the
    chain has no cycle. Traversal stops at the direct terminal
    ``done``/``dropped`` target (due), the first active target
    with no further work-item edge (pending when its
    status is known), a later terminal ``done``/``dropped`` target (pending
    when its status is known after confirming no cycle), or an unsupported
    condition (cycle including back to the waiter,
    missing/malformed/unavailable evidence, or needing another hop beyond
    ``object_wait_chain_limit``). The bound counts
    target threads including the first and mirrors
    ``check_object_wait_registration(max_hops=...)`` without re-reading
    threads; each waiter still charges exactly one ``replay_budget`` unit
    regardless of chain length.

    Advisory pre-cutover projection over a global unfiltered catalog: open
    work and held doing work without a wait are decided exactly; blocked or
    wait-bearing doing work is revalidated per wait kind (``object_resolved``,
    ``code_change``, ``outside_fact``, ``deadline``, ``ci``,
    ``publication_ci`` with optional strict descendants, ``proposal_merged``)
    through injected trusted, authorized, non-consuming lookups that never
    touch local files, wall-clock, VCS, or dispatch. Due candidates keep their
    recorded ``blocked``/``doing`` status; pending waits are excluded except
    for a blocked ``code_change`` waiter whose holder is the sole writer in
    the explicit ``writer_roles`` set, which appears as held-open ``open`` work
    without its wait. Unsupported or unreadable waits are excluded.
    ``wait_outcomes`` counts those states for role-visible wait-bearing
    candidates in the supplied catalog only; it
    does not prove source-wide coverage or store/runtime parity.
    ``capacity_wait_outcomes`` further counts pending and unsupported waits
    among role-held ``doing`` candidates in that same supplied active catalog;
    it is a subset diagnostic, not the store's ``held_pending_waits`` result.
    Unsupported evidence leaves ``coverage_complete`` false;
    ``source_coverage_proved`` stays false. The optional ``writer_roles`` set
    contains project role names. An unchanged blocked ``code_change`` wait is
    exposed as held-open work only when the visible holder is the sole writer;
    the result still observes doing capacity. Without this explicit set, no
    sole-writer inference is made. Extra proof work is bounded by explicit
    caller budgets (``replay_budget`` with
    ``object_wait_chain_limit``, ``outside_fact_budget``, ``ci_budget``,
    ``publication_ci_budget`` with ``publication_ci_descendant_budget``,
    ``proposal_merged_budget``); the caller supplies ``object_wait_chain_limit``
    explicitly (the development policy value is 64; no default is invented).
    Missing
    or invalid budget/configuration raises ``ConversionError`` and never
    implies pending. Ordering is status, normalized UTC-microsecond creation
    time, then item id. Generated keyset cursors bind the exact role principal;
    a cursor reused by another role is refused instead of silently skipping
    that role's earlier items. The projection is pure: no writes, reconciliation,
    status changes, delivery, acknowledgement, wake, or runtime wiring, and
    ``runtime_parity`` remains false. See
    ``examples/development/README.md#work-ready-projection-contract`` for the
    detailed contract.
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
    if not _role_principal(role):
        raise ConversionError("invalid ready-work role principal")
    if (writer_roles is not None
            and (not isinstance(writer_roles, (set, frozenset))
                 or any(not isinstance(name, str) or ROLE.fullmatch(name) is None
                        for name in writer_roles))):
        raise ConversionError("invalid ready-work writer roles")
    if type(capacity_limit) is not int or not 1 <= capacity_limit <= MAX_PAGE_ROWS:
        raise ConversionError("invalid ready-work capacity limit")
    if type(limit) is not int or not 1 <= limit <= MAX_PAGE_ROWS:
        raise ConversionError("invalid ready-work page size")
    if local_report:
        if cursor is not None:
            raise ConversionError("local reports require an unpaged catalog")
        limit = MAX_ACTIVE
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
    if object_wait_chain_limit is not None and type(object_wait_chain_limit) is not int:
        raise ConversionError("invalid ready-work object wait chain limit")
    if object_wait_chain_limit is not None and object_wait_chain_limit < 0:
        raise ConversionError("invalid ready-work object wait chain limit")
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
    after = _cursor_key(cursor, role)
    doing_in_use = 0
    parsed = []
    seen_items, seen_candidates = set(), set()
    for entry in catalog["active"]:
        view, row, key = _row(entry)
        doing_in_use += occupies_slot(view, role)
        item_id, candidate_id = row["id"], entry["id"]
        if item_id in seen_items:
            raise ConversionError("duplicate ready-work item")
        if candidate_id in seen_candidates:
            raise ConversionError("duplicate ready-work catalog candidate")
        seen_items.add(item_id)
        seen_candidates.add(candidate_id)
        parsed.append((view, row, key, entry.get("tail_event") if local_report else None))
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
    for view, row, key, event in parsed:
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
                    validated_wait = validate_outside_fact_wait(wait_value)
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
        if local_report and isinstance(wait_value, dict):
            kind = wait_value.get("kind")
            if kind in ("ci", "publication_ci") or (kind == "proposal_merged" and (
                    proposal_merged_status_lookup is None or not proposal_merged_budget)):
                continue  # No local reader: keep this waiter unknown.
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
        if target is not None and target != row["id"]:
            has_relevant = True
    object_statuses = frozenset()
    if has_relevant:
        if replay_budget is None or type(replay_budget) is not int or replay_budget < 1:
            raise ConversionError("ready-work object waits require a positive replay budget")
        if (object_wait_chain_limit is None or type(object_wait_chain_limit) is not int
                or object_wait_chain_limit < 1):
            raise ConversionError("ready-work object waits require a positive object wait chain limit")
        if queue_query is None or not callable(queue_query):
            raise ConversionError("ready-work object waits require a queue query")
        if not isinstance(schema, dict):
            raise ConversionError("ready-work object waits require a declared schema")
        try:
            object_statuses = frozenset(work_view.status_choices())
        except Exception:
            # Invalid or unavailable userland policy cannot prove a target pending.
            object_statuses = frozenset()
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
    wait_outcomes = {"due": 0, "pending": 0}
    doing_waiters = 0
    doing_wait_outcomes = {"due": 0, "pending": 0}

    unknown = {}
    latest_due = earliest_pending = None

    def record_wait_outcome(outcome, status):
        if local_report:
            del unknown[row["id"]]
        wait_outcomes[outcome] += 1
        if status == "doing":
            doing_wait_outcomes[outcome] += 1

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

    for view, row, key, event in parsed:
        status, holder = row["status"], row["holder"]
        visible = _visible(status, holder)
        if not visible:
            continue
        wait = view.get("wait")
        if status == "doing" and wait is not None:
            doing_waiters += 1
        is_wait_bearing = (status == "blocked" or wait is not None)
        if not is_wait_bearing:
            select(row, key)
            continue
        if local_report:
            unknown[row["id"]] = status
        if isinstance(wait, dict) and wait.get("kind") == "deadline":
            try:
                validated_wait = validate_deadline_wait(wait)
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
                if latest_due is None or due_at > latest_due:
                    latest_due = due_at
                record_wait_outcome("due", status)
                due_row = dict(row)
                due_row["wait"] = wait
                select(due_row, key)
            else:
                if earliest_pending is None or due_at < earliest_pending:
                    earliest_pending = due_at
                record_wait_outcome("pending", status)
            continue
        if isinstance(wait, dict) and wait.get("kind") == "code_change":
            try:
                validated_wait = validate_code_change_wait(wait)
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
                record_wait_outcome("pending", status)
                if (status == "blocked" and holder == role
                        and writer_roles == {role[len("role:"):]}):
                    open_row = dict(row)
                    open_row["status"] = "open"
                    open_row.pop("wait", None)
                    open_row.pop("blocked_since", None)
                    select(open_row, (STATUS_ORDER["open"], *key[1:]))
                continue
            record_wait_outcome("due", status)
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
            record_wait_outcome("due", status)
            due_row = dict(row)
            due_row["wait"] = wait
            select(due_row, key)
            continue
        if local_report and isinstance(wait, dict) and wait.get("kind") in ("ci", "publication_ci"):
            if remaining_ci and local_ci_due is not None:
                remaining_ci -= 1
                try:
                    validate = _validate_ci_wait if wait["kind"] == "ci" else _validate_publication_ci_wait
                    due = validate(wait) == wait and local_ci_due(row, wait, event) is True
                except Exception:
                    due = False
                if due:
                    record_wait_outcome("due", status)
                    select(dict(row, wait=wait), key)
                    continue
            unsupported += 1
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
                record_wait_outcome("due", status)
                due_row = dict(row)
                due_row["wait"] = wait
                select(due_row, key)
                continue
            if verdict == "pending":
                record_wait_outcome("pending", status)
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
                record_wait_outcome("due", status)
                due_row = dict(row)
                due_row["wait"] = wait
                select(due_row, key)
                continue
            if verdict == "pending":
                record_wait_outcome("pending", status)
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
            request = proposal_request(row, validated_wait)
            if event is not None:
                request["wait_event"] = event
            try:
                evidence = proposal_merged_status_lookup(request)
            except Exception:
                unsupported += 1
                continue
            verdict = _proposal_merged_verdict(validated_wait, row, evidence, local_report=local_report, event=event)
            if verdict == "due":
                record_wait_outcome("due", status)
                due_row = dict(row)
                due_row["wait"] = wait
                select(due_row, key)
                continue
            if verdict == "pending":
                record_wait_outcome("pending", status)
                continue
            unsupported += 1
            continue
        try:
            target = object_wait_target(wait)
        except ConversionError:
            unsupported += 1
            continue
        if target is None or target == row["id"]:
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
            # Bounded wait chain mirroring check_object_wait_registration:
            # one exact replay per target, no re-reads, one replay_budget unit
            # per waiter regardless of chain length.
            seen = {row["id"]}
            target_hops = 0
            current = target
            while True:
                if current in seen:
                    unsupported += 1
                    break
                if target_hops >= object_wait_chain_limit:
                    unsupported += 1
                    break
                target_thread = work_view.project_thread(
                    read_item, current, schema,
                    snapshot_lookup=snapshot_lookup, message_lookup=message_lookup)
                if target_thread is None:
                    unsupported += 1
                    break
                target_view = target_thread.get("item")
                if not isinstance(target_view, dict) or target_view.get("item") != current:
                    unsupported += 1
                    break
                target_hops += 1
                target_status = target_view.get("status")
                if target_hops == 1 and target_status in work_view.TERMINAL:
                    record_wait_outcome("due", status)
                    due_row = dict(row)
                    due_row["wait"] = wait
                    select(due_row, key)
                    break
                follow = current_object_target(target_view)
                if follow is None:
                    if isinstance(target_status, str) and target_status in object_statuses:
                        record_wait_outcome("pending", status)
                    else:
                        unsupported += 1
                    break
                seen.add(current)
                current = follow
                continue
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
    next_cursor = _cursor_token(rows[-1], role) if truncated and rows else None
    fallback = ordering_fallback_count > 0
    local = {}
    if local_report:
        local = dict(unknown=unknown, deadline_window=[t and t.isoformat() for t in (latest_due, earliest_pending)])
    return {**local,
            "items": rows, "total": total, "cursor": cursor,
            "next_cursor": next_cursor, "overflow_count": overflow,
            "truncated": truncated, "coverage_complete": unsupported == 0,
            "source_coverage_proved": False,
            "wait_outcomes": {"scope": "role_visible_supplied_catalog_waiters",
                              "due": wait_outcomes["due"],
                              "pending": wait_outcomes["pending"],
                              "unsupported": unsupported},
            "capacity_wait_outcomes": {
                "scope": "role_held_doing_waiters_in_supplied_active_catalog",
                "pending": doing_wait_outcomes["pending"],
                "unsupported": (doing_waiters - doing_wait_outcomes["due"]
                                - doing_wait_outcomes["pending"])},
            "unsupported_count": unsupported, "capacity_in_use": doing_in_use,
            "capacity_scope": "role_held_doing_items_in_supplied_active_catalog",
            "capacity_limit": capacity_limit,
            "ordering_basis": ("status_created_at_item_id_legacy_id_fallback_v1"
                               if fallback else "status_created_at_item_id_v1"),
            "ordering_fallback_count": ordering_fallback_count,
            "ordering_complete": not fallback, "runtime_parity": False}
