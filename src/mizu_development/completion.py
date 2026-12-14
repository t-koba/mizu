"""Delivery bindings and completion contracts for development work history."""
import dataclasses
import math

from mizu.errors import Denied
from mizu.fs import DIGEST, canonical, digest

VERIFIED_SNAPSHOT = "verified_snapshot_v1"
HOLDER_ATTESTATION = "holder_attestation_v1"
POLICIES = (VERIFIED_SNAPSHOT, HOLDER_ATTESTATION)
# Durable format ceilings, not deployment budgets. Replay never consults config.
MAX_EVIDENCE_BYTES = 65536
MAX_EVIDENCE_DEPTH = 32


@dataclasses.dataclass(frozen=True)
class CompletionEvidence:
    default: str = VERIFIED_SNAPSHOT
    maximum_evidence_bytes: int = 8192
    by_role: dict[str, str] = dataclasses.field(default_factory=dict)
    reopen_roles: tuple[str, ...] = ()

    def for_actor(self, actor: str) -> str:
        return self.by_role.get(actor, self.default)


def validate_attestation(evidence, maximum_bytes=MAX_EVIDENCE_BYTES):
    """Validate finite JSON without coercing or dropping any attachment fields."""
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
        raise Denied(f"{HOLDER_ATTESTATION}: evidence object is required")
    try:
        visit(evidence, 0)
        size = len(canonical(evidence))
    except (ValueError, TypeError, RecursionError, UnicodeError):
        raise Denied(f"{HOLDER_ATTESTATION}: evidence must be finite JSON within format depth") from None
    if size > maximum_bytes:
        raise Denied(f"{HOLDER_ATTESTATION}: evidence exceeds maximum_evidence_bytes")
    statement = evidence.get("statement")
    if not isinstance(statement, str) or not statement.strip():
        raise Denied(f"{HOLDER_ATTESTATION}: evidence.statement is required")


def recorded_policy(record):
    policy = record.get("completion_policy", VERIFIED_SNAPSHOT)
    if policy not in POLICIES:
        raise Denied("completion_policy: unknown completion contract")
    return policy


def snapshot_completion(record):
    return record["status"] == "done" and recorded_policy(record) == VERIFIED_SNAPSHOT


def select(config, actor, status, snapshot_id, evidence):
    """Apply current actor settings only to fresh requests."""
    policy = config.for_actor(actor)
    if evidence is not None and status != "done":
        raise Denied(f"{policy}: inline evidence is accepted only for done")
    if status == "done":
        if policy == VERIFIED_SNAPSHOT and evidence is not None:
            raise Denied(f"{policy}: inline evidence is not accepted")
        if policy == HOLDER_ATTESTATION:
            validate_attestation(evidence, config.maximum_evidence_bytes)
            if snapshot_id is not None:
                raise Denied(f"{policy}: snapshot-related fields must be null")
    return policy, status == "doing" and snapshot_id is not None


def check_holder(previous, status, actor, policy):
    if (status == "done" and policy == HOLDER_ATTESTATION
            and previous["status"] != "dropped" and actor != previous["holder"]):
        raise Denied(f"{policy}: ordinary completion requires the current holder")


def attach(store, current, record, policy, snapshot_id, evidence, binding_request):
    """Construct evidence under the caller's record and publication guards."""
    status = record["status"]
    if status == "done" and policy == VERIFIED_SNAPSHOT:
        delivery = current.get("delivery")
        if not delivery or snapshot_id != delivery["snapshot_id"]:
            raise Denied("verified_snapshot_v1: Completion requires a prior exact snapshot delivery binding")
        snapshot = store.snapshots.get(snapshot_id)
        verification = snapshot.get("verification")
        if (current["status"] == "dropped" or not isinstance(verification, dict)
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
            if not isinstance(verification, dict):
                message = "verified_snapshot_v1: Completion snapshot must have passing digest-bound verification"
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
            receipt = store.acceptance_receipt(verification.get("receipt_id"))
            record["verification_scope"] = digest(canonical(receipt["scope"]))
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


def stored_policy(record):
    policy = recorded_policy(record)
    if ("completion_policy" in record) != ("completion_evidence" in record):
        raise Denied(f"{policy}: completion policy and evidence fields must appear together")
    if record.get("status") != "done" and "completion_policy" in record:
        raise Denied(f"{policy}: only done records carry completion policy and evidence")
    if policy == VERIFIED_SNAPSHOT and record.get("completion_evidence") is not None:
        raise Denied(f"{policy}: inline evidence is not accepted")
    return policy


def validate_delivery(store, previous, record, *, verify_snapshots: bool = True):
    """Replay the explicit binding, without consulting mutable history/config."""
    snapshot = None
    strict_done = snapshot_completion(record)
    # Projections may skip old manifests, never a completion proof, even
    # on a source-backed sidecar hit. Attestations need no manifest.
    if record["status"] == "done":
        verify_snapshots = strict_done
    marked = "delivery_schema" in record
    if "delivery_schema" in previous and not marked:
        raise Denied("A work-item transition cannot remove the delivery schema")
    if not marked:
        return False, None
    if type(record["delivery_schema"]) is not int or record["delivery_schema"] != 1:
        raise Denied("Invalid work-item delivery schema")
    delivery = record["delivery"]
    # Only the validated reopen event may discard an active binding.
    clearing = "reopen" in record and delivery is None
    binding = delivery != previous.get("delivery") and not clearing
    if binding:
        if previous["status"] != "doing" or record["status"] != "doing":
            raise Denied("Delivery binding requires doing-to-doing")
        if (not isinstance(delivery, dict)
                or set(delivery) != {"snapshot_id", "code_digest", "binding_rev"}
                or type(delivery["binding_rev"]) is not int
                or delivery["binding_rev"] != record["rev"]):
            raise Denied("Invalid work-item delivery binding")
    if delivery is not None:
        if (not isinstance(delivery, dict) or not isinstance(delivery.get("snapshot_id"), str)
                or not DIGEST.fullmatch(delivery["snapshot_id"])
                or not isinstance(delivery.get("code_digest"), str)
                or not DIGEST.fullmatch(delivery["code_digest"])):
            raise Denied("Invalid delivery snapshot")
        if verify_snapshots:
            snapshot = store.snapshots.binding(delivery["snapshot_id"])
            if (snapshot.get("id") != delivery["snapshot_id"]
                    or snapshot.get("code_digest") != delivery["code_digest"]):
                raise Denied("Delivery does not match its immutable snapshot")
    if strict_done:
        if (delivery is None or delivery != previous.get("delivery")
                or record["snapshot_id"] != delivery["snapshot_id"]):
            raise Denied("verified_snapshot_v1: Completion requires a prior exact snapshot delivery binding")
    return binding, snapshot


def validate_retained(store, verification, code_digest, scope_digest, snapshot_id):
    if (not isinstance(verification, dict)
            or set(verification) != {"source", "receipt_id", "passed", "code_digest"}
            or verification["source"] != "retained_acceptance"
            or verification["passed"] is not True
            or verification["code_digest"] != code_digest
            or not isinstance(verification["receipt_id"], str)
            or not DIGEST.fullmatch(verification["receipt_id"])
            or not isinstance(scope_digest, str) or not DIGEST.fullmatch(scope_digest)):
        raise Denied("verified_snapshot_v1: Invalid retained completion verification")
    receipt = store.acceptance_receipt(verification["receipt_id"])
    if (receipt["code_digest"] != code_digest
            or digest(canonical(receipt["scope"])) != scope_digest
            or receipt["schema"] == 2 and receipt["scope"]["ci"]["snapshot_id"] != snapshot_id):
        raise Denied("verified_snapshot_v1: Completion acceptance receipt code or scope mismatch")


def validate_completion(store, previous, record, policy, delivery_snapshot):
    status = record["status"]
    if status == "done" and policy == HOLDER_ATTESTATION:
        validate_attestation(record.get("completion_evidence"))
        if any(record.get(key) is not None for key in
               ("snapshot_id", "verification", "delivered_tree", "verification_scope")):
            raise Denied(f"{policy}: snapshot-related fields must be null")
        if previous["status"] == "dropped" and record["reason"] is None:
            raise Denied(f"{policy}: dropped correction requires a nonempty reason")
    elif status == "done":
        sid, verification = record["snapshot_id"], record["verification"]
        if (not isinstance(sid, str) or not DIGEST.fullmatch(sid)
                or not isinstance(verification, dict) or verification.get("passed") is not True
                or not isinstance(verification.get("code_digest"), str)
                or not DIGEST.fullmatch(verification["code_digest"])):
            raise Denied("verified_snapshot_v1: passing digest-bound verification required")
        snapshot = delivery_snapshot if delivery_snapshot is not None else store.snapshots.binding(sid)
        code_digest = snapshot["code_digest"]
        if verification["code_digest"] != code_digest:
            raise Denied("verified_snapshot_v1: Completion evidence does not match its delivery")
        retained = verification.get("source") == "retained_acceptance"
        if retained and "delivery_schema" in record:
            validate_retained(store, verification, code_digest, record["verification_scope"], sid)
        elif (record.get("verification_scope") is not None
                or snapshot.get("id") != sid
                or snapshot.get("verification") != verification
                or verification["code_digest"] != snapshot.get("code_digest")):
            raise Denied("verified_snapshot_v1: Completion evidence does not match its verified snapshot")
        if previous["status"] == "dropped" and (not retained or "delivery_schema" not in record):
            raise Denied("verified_snapshot_v1: Dropped correction requires independently retained acceptance")
        # A closure states the tree that carries its delivery. A record
        # written before the claim existed stays readable history; a
        # closure that states a tree its snapshot does not carry fails.
        if "delivered_tree" in record and record["delivered_tree"] != code_digest:
            raise Denied("verified_snapshot_v1: Completion does not name the tree that carries the delivery")
    elif (record["snapshot_id"] is not None or record["verification"] is not None
            or record.get("delivered_tree") is not None
            or record.get("verification_scope") is not None):
        raise Denied("Only completed work items carry snapshot evidence")


def validate_page(store, current, last_transition, history):
    """Check projected delivery manifests once per snapshot on this page."""
    verified_snapshots = {}
    current_delivery = current.get("delivery")
    if current_delivery is not None:
        if current["status"] == "done":
            if recorded_policy(current) == VERIFIED_SNAPSHOT:
                # Only snapshot completion validated this manifest as proof.
                snapshot_id = current_delivery["snapshot_id"]
                verified_snapshots[snapshot_id] = current_delivery["code_digest"]
        else:
            if last_transition is None:
                raise Denied("Current delivery lacks a validated transition")
            _, snapshot = validate_delivery(store, *last_transition)
            verified_snapshots[current_delivery["snapshot_id"]] = snapshot["code_digest"]
    for record in history:
        delivery = record.get("delivery")
        if delivery is None:
            continue
        snapshot_id = delivery["snapshot_id"]
        if snapshot_id not in verified_snapshots:
            snapshot = store.snapshots.binding(snapshot_id)
            if snapshot.get("id") != snapshot_id:
                raise Denied("Delivery does not match its immutable snapshot")
            verified_snapshots[snapshot_id] = snapshot.get("code_digest")
        if verified_snapshots[snapshot_id] != delivery["code_digest"]:
            raise Denied("Delivery does not match its immutable snapshot")


def closed_fields(item):
    row = {}
    row["snapshot_id"] = item.get("snapshot_id")
    row["delivered_tree"] = item.get("delivered_tree")
    if "completion_policy" in item:
        row["completion_policy"] = item["completion_policy"]
    if snapshot_completion(item):
        if not isinstance(row["snapshot_id"], str) or not DIGEST.fullmatch(row["snapshot_id"]):
            raise Denied("Closed done item lacks snapshot evidence")
        if row["delivered_tree"] is not None and (
                not isinstance(row["delivered_tree"], str)
                or not DIGEST.fullmatch(row["delivered_tree"])):
            raise Denied("Closed done item carries an invalid delivery tree")
    elif row["snapshot_id"] is not None or row["delivered_tree"] is not None:
        raise Denied("Only completed work items carry snapshot evidence")
    return row
