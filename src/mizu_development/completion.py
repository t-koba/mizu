"""Delivery bindings and completion contracts for development work history."""
import dataclasses
import math
import re

from mizu.errors import Denied
from mizu.fs import DIGEST, canonical, digest

VERIFIED_SNAPSHOT = "verified_snapshot_v1"
HOLDER_ATTESTATION = "holder_attestation_v1"
POLICIES = (VERIFIED_SNAPSHOT, HOLDER_ATTESTATION)
# Durable format ceilings, not deployment budgets. Replay never consults config.
MAX_EVIDENCE_BYTES = 65536
MAX_EVIDENCE_DEPTH = 32
MAX_POLICY_CHARS = 64
POLICY_ID = re.compile(r"[a-z0-9][a-z0-9_.-]*")

PROOF_FIELDS = ("snapshot_id", "verification", "delivered_tree", "verification_scope")


@dataclasses.dataclass(frozen=True)
class CompletionEvidence:
    default: str = VERIFIED_SNAPSHOT
    maximum_evidence_bytes: int = 8192
    by_role: dict[str, str] = dataclasses.field(default_factory=dict)
    reopen_roles: tuple[str, ...] = ()

    def for_actor(self, actor: str) -> str:
        return self.by_role.get(actor, self.default)


def _check_object(evidence, maximum_bytes, label):
    """Refuse non-finite JSON, non-string keys, depth and byte overruns."""
    def visit(value, depth):
        if depth > MAX_EVIDENCE_DEPTH:
            raise ValueError
        if type(value) is dict:
            for key, child in value.items():
                if type(key) is not str:
                    raise ValueError
                visit(child, depth + 1)
        elif type(value) is list:
            for child in value:
                visit(child, depth + 1)
        elif type(value) is float:
            if not math.isfinite(value):
                raise ValueError
        elif value is not None and type(value) not in (str, int, bool):
            raise ValueError

    if not isinstance(evidence, dict):
        raise Denied(f"{label} object is required")
    try:
        visit(evidence, 0)
        size = len(canonical(evidence))
    except (ValueError, TypeError, RecursionError, UnicodeError):
        raise Denied(f"{label} must be finite JSON within format depth") from None
    if size > maximum_bytes:
        raise Denied(f"{label} exceeds maximum_evidence_bytes")


def validate_attestation(evidence, maximum_bytes):
    _check_object(evidence, maximum_bytes, f"{HOLDER_ATTESTATION}: evidence")
    statement = evidence.get("statement")
    if not isinstance(statement, str) or not statement.strip():
        raise Denied(f"{HOLDER_ATTESTATION}: evidence.statement is required")


def validate_pair(record):
    """Historical facts have format bounds, not a live policy allowlist."""
    if record["status"] != "done":
        if "completion_policy" in record or "completion_evidence" in record:
            raise Denied("Only done records carry completion policy and evidence")
        return
    if "completion_policy" not in record or "completion_evidence" not in record:
        raise Denied("Done requires completion_policy and completion_evidence")
    policy = record["completion_policy"]
    if not isinstance(policy, str) or len(policy) > MAX_POLICY_CHARS or not POLICY_ID.fullmatch(policy):
        raise Denied("Invalid completion_policy identifier")
    if record["completion_evidence"] is not None:
        _check_object(record["completion_evidence"], MAX_EVIDENCE_BYTES, "completion_evidence")


def snapshot_completion(record):
    return record["status"] == "done" and record.get("snapshot_id") is not None


def select(config, actor, status, snapshot_id, evidence):
    """Apply current actor settings only to fresh requests."""
    policy = config.for_actor(actor)
    if evidence is not None and status != "done":
        raise Denied(f"{policy}: inline evidence is accepted only for done")
    if status == "done":
        if policy not in POLICIES:
            raise Denied("Unknown completion contract")
        if policy == VERIFIED_SNAPSHOT and evidence is not None:
            raise Denied(f"{policy}: inline evidence is not accepted")
        if policy == HOLDER_ATTESTATION:
            validate_attestation(evidence, config.maximum_evidence_bytes)
            if snapshot_id is not None:
                raise Denied(f"{policy}: snapshot-related fields must be null")
    return policy, status == "doing" and snapshot_id is not None


def check_holder(previous, status, actor, policy, reason):
    if status != "done" or policy != HOLDER_ATTESTATION:
        return
    if previous["status"] == "dropped":
        if not isinstance(reason, str) or not reason.strip():
            raise Denied(f"{policy}: dropped correction requires a nonempty reason")
    elif actor != previous["holder"]:
        raise Denied(f"{policy}: ordinary completion requires the current holder")


def attach(store, current, record, policy, snapshot_id, evidence, binding_request):
    """Construct evidence under the caller's record and publication guards."""
    status = record["status"]
    if status == "done" and policy == VERIFIED_SNAPSHOT:
        delivery = current.get("delivery")
        if not delivery or snapshot_id != delivery["snapshot_id"]:
            raise Denied(f"{policy}: Completion requires a prior exact snapshot delivery binding")
        snapshot = store.snapshots.get(snapshot_id)
        if snapshot["id"] != snapshot_id or snapshot["code_digest"] != delivery["code_digest"]:
            raise Denied("Delivery does not match its immutable snapshot")
        verification = snapshot.get("verification")
        if (current["status"] == "dropped" or not isinstance(verification, dict)
                or verification.get("source") == "retained_acceptance"
                or verification.get("passed") is not True
                or verification.get("code_digest") != snapshot["code_digest"]):
            diagnostic = None
            if store.effective_verification is not None:
                # Explicit proof-only callbacks remain authoritative for
                # standalone callers and existing project integrations.
                verification = store.effective_verification(snapshot)
            elif store.effective_verification_projection is not None:
                verification, diagnostic = store.effective_verification_projection(snapshot)
            else:
                verification = None
            if (not isinstance(verification, dict) or verification.get("passed") is not True
                    or verification.get("code_digest") != delivery["code_digest"]):
                message = f"{policy}: Completion snapshot must have passing digest-bound verification"
                # Emit only fixed reason tokens, never receipt contents,
                # paths, or arbitrary diagnostic text from a callback.
                if isinstance(diagnostic, dict):
                    cause = diagnostic.get("reason")
                    if cause in ("nonempty_cache_input", "cache_input_unbound",
                                  "cache_input_unclassified", "cache_owned"):
                        message += f": {cause}"
                        if cause == "nonempty_cache_input" and diagnostic.get("allow_nonempty_cache") is False:
                            message += " (allow_nonempty_cache=false)"
                raise Denied(message)
            if current["status"] == "dropped" and verification.get("source") != "retained_acceptance":
                raise Denied(f"{policy}: Dropped correction requires independently retained acceptance")
            record["verification_scope"] = _retained_scope(store, verification, delivery["code_digest"], snapshot_id)
        record.update(snapshot_id=snapshot_id, verification=verification,
                      delivered_tree=delivery["code_digest"])
    elif binding_request:
        if current["status"] != "doing":
            raise Denied("Delivery binding requires doing-to-doing")
        snapshot = store.snapshots.get(snapshot_id)
        if snapshot_id not in store.snapshots._history_ids():
            raise Denied("Delivery snapshot must be retained published history")
        record["delivery"] = {"snapshot_id": snapshot_id, "code_digest": snapshot["code_digest"],
                              "binding_rev": record["rev"]}
    elif snapshot_id is not None:
        raise Denied("Only completed work items carry snapshot evidence")
    if status == "done":
        record["completion_policy"] = policy
        record["completion_evidence"] = evidence


def validate_delivery(store, previous, record, *, verify_snapshots: bool = True):
    """Validate each binding at introduction, not on every inherited copy."""
    if type(record["delivery_schema"]) is not int or record["delivery_schema"] != 1:
        raise Denied("Invalid work-item delivery schema")
    delivery = record["delivery"]
    # Only the validated reopen event may discard an active binding.
    clearing = "reopen" in record and delivery is None
    binding = delivery != previous.get("delivery") and not clearing
    if delivery is not None and (not isinstance(delivery, dict) or type(delivery.get("binding_rev")) is not int):
        raise Denied("Invalid work-item delivery binding")
    if binding:
        if previous["status"] != "doing" or record["status"] != "doing":
            raise Denied("Delivery binding requires doing-to-doing")
        if (delivery is None or set(delivery) != {"snapshot_id", "code_digest", "binding_rev"}
                or delivery["binding_rev"] != record["rev"]):
            raise Denied("Invalid work-item delivery binding")
        if (not isinstance(delivery["snapshot_id"], str)
                or not DIGEST.fullmatch(delivery["snapshot_id"])
                or not isinstance(delivery["code_digest"], str)
                or not DIGEST.fullmatch(delivery["code_digest"])):
            raise Denied("Invalid delivery snapshot")
        if verify_snapshots:
            _check_delivery(store, delivery)
    return binding


def _retained_scope(store, verification, code_digest, snapshot_id):
    if (set(verification) != {"source", "receipt_id", "passed", "code_digest"}
            or verification["source"] != "retained_acceptance"
            or verification["passed"] is not True
            or not isinstance(verification["receipt_id"], str)
            or not DIGEST.fullmatch(verification["receipt_id"])):
        raise Denied("Invalid retained completion verification")
    receipt = store.acceptance_receipt(verification["receipt_id"])
    if (receipt["code_digest"] != code_digest
            or receipt["schema"] == 2 and receipt["scope"]["ci"]["snapshot_id"] != snapshot_id):
        raise Denied("Completion acceptance receipt code or snapshot mismatch")
    return digest(canonical(receipt["scope"]))


def validate_completion(store, record):
    """Always check attached proof, even when skipping old delivery manifests."""
    if not any(record[key] is not None for key in PROOF_FIELDS):
        return
    if record["status"] != "done":
        raise Denied("Only completed work items carry snapshot evidence")
    sid, verification = record["snapshot_id"], record["verification"]
    if (not isinstance(sid, str) or not DIGEST.fullmatch(sid)
            or not isinstance(verification, dict) or type(verification.get("passed")) is not bool):
        raise Denied("Invalid completion snapshot proof")
    snapshot = store.snapshots.binding(sid)
    code = snapshot["code_digest"]
    if (snapshot["id"] != sid or verification.get("code_digest") != code or record["delivered_tree"] != code):
        raise Denied("Completion evidence does not match its immutable snapshot")
    scope = record["verification_scope"]
    if verification.get("source") == "retained_acceptance":
        if scope != _retained_scope(store, verification, code, sid):
            raise Denied("Completion acceptance receipt scope mismatch")
    elif scope is not None or canonical(snapshot.get("verification")) != canonical(verification):
        raise Denied("Completion evidence does not match its verified snapshot")


def _check_delivery(store, delivery, verified_code=None):
    sid = delivery["snapshot_id"]
    if verified_code is None:
        snapshot = store.snapshots.binding(sid)
        if snapshot["id"] != sid:
            raise Denied("Delivery does not match its immutable snapshot")
        verified_code = snapshot["code_digest"]
    if verified_code != delivery["code_digest"]:
        raise Denied("Delivery does not match its immutable snapshot")


def validate_page(store, current, history=()):
    """Only projected deliveries remain unchecked after a manifest-light replay."""
    rows = (current, *history)
    verified = {row["snapshot_id"]: row["delivered_tree"] for row in rows if snapshot_completion(row)}
    for row in rows:
        delivery = row.get("delivery")
        if delivery is not None:
            sid = delivery["snapshot_id"]
            _check_delivery(store, delivery, verified.get(sid))
            verified[sid] = delivery["code_digest"]


def closed_fields(item):
    validate_pair(item)
    row = {key: item.get(key) for key in ("snapshot_id", "delivered_tree")}
    if "completion_policy" in item:
        row["completion_policy"] = item["completion_policy"]
    if snapshot_completion(item):
        if not isinstance(row["snapshot_id"], str) or not DIGEST.fullmatch(row["snapshot_id"]):
            raise Denied("Closed done item lacks snapshot evidence")
        if (not isinstance(row["delivered_tree"], str)
                or not DIGEST.fullmatch(row["delivered_tree"])):
            raise Denied("Closed done item carries an invalid delivery tree")
    elif row["snapshot_id"] is not None or row["delivered_tree"] is not None:
        raise Denied("Only completed work items carry snapshot evidence")
    return row
