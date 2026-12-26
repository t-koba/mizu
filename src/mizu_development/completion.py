"""Delivery bindings and deployment-declared completion contracts.

Live `done` requirements come only from deployment configuration
(`[completion_evidence.policies.<id>.ordinary/dropped]`). History keeps format
bounds and exact proof checks; replay never consults live policy. No live
decision branches on a deployment identifier.
"""
import dataclasses
import math
import re

from mizu.errors import ConfigError, Denied
from mizu.fs import DIGEST, canonical, digest

# Durable format ceilings, not deployment budgets. Replay never consults config.
MAX_EVIDENCE_BYTES = 65536
MAX_EVIDENCE_DEPTH = 32
MAX_POLICY_CHARS = 64
POLICY_ID = re.compile(r"[a-z0-9][a-z0-9_.-]*")
PROOF_FIELDS = ("snapshot_id", "verification", "delivered_tree", "verification_scope")


def valid_policy_id(value):
    return isinstance(value, str) and len(value) <= MAX_POLICY_CHARS and POLICY_ID.fullmatch(value) is not None


@dataclasses.dataclass(frozen=True)
class CompletionRule:
    """One case of a deployment policy: ordinary or dropped correction."""

    require_holder: bool
    require_reason: bool
    required_keys: tuple[str, ...]
    require_delivery: bool
    require_snapshot: bool
    require_retained: bool


@dataclasses.dataclass(frozen=True)
class CompletionPolicy:
    ordinary: CompletionRule
    dropped: CompletionRule

    def for_status(self, previous_status):
        return getattr(self, completion_case(previous_status))

    def needs_publication_lock(self):
        # Previous status is known only after locking the record.
        return any(r.require_snapshot and not r.require_delivery for r in (self.ordinary, self.dropped))


@dataclasses.dataclass(frozen=True)
class CompletionEvidence:
    default: str = ""
    maximum_evidence_bytes: int = 8192
    by_role: dict[str, str] = dataclasses.field(default_factory=dict)
    reopen_roles: tuple[str, ...] = ()
    policies: dict[str, CompletionPolicy] = dataclasses.field(default_factory=dict)

    def for_actor(self, actor: str) -> str:
        return self.by_role.get(actor, self.default)


RULE_FIELDS = frozenset(f.name for f in dataclasses.fields(CompletionRule))
COMPLETION_FIELDS = {"completion_rule", "completion_policy", "completion_evidence"}


def rule_error(raw):
    """The same declaration grammar applies to configuration and durable facts."""
    if not isinstance(raw, dict) or set(raw) != RULE_FIELDS:
        return " must declare all completion requirements"
    for flag in RULE_FIELDS - {"required_keys"}:
        if type(raw[flag]) is not bool:
            return f".{flag} must be a boolean"
    keys = raw["required_keys"]
    if (not isinstance(keys, list) or any(not isinstance(k, str) or not k.strip() for k in keys)
            or len(set(keys)) != len(keys)):
        return ".required_keys must list unique nonblank keys"


def _completion_rule(raw, where) -> CompletionRule:
    if error := rule_error(raw):
        raise ConfigError(where + error)
    if raw["require_retained"] and not raw["require_snapshot"]:
        raise ConfigError(where + ".require_retained requires require_snapshot")
    return CompletionRule(**dict(raw, required_keys=tuple(raw["required_keys"])))


def parse(raw, roles) -> CompletionEvidence:
    from mizu.config import keys, number
    keys(raw, {"default", "maximum_evidence_bytes", "by_role", "reopen_roles", "policies"},
         "completion_evidence")
    default = raw.get("default", "")
    maximum = raw.get("maximum_evidence_bytes", CompletionEvidence.maximum_evidence_bytes)
    overrides = raw.get("by_role", {})
    raw_policies = raw.get("policies", {})
    reopen_roles = raw.get("reopen_roles", [])
    if not isinstance(overrides, dict) or any(role not in roles for role in overrides):
        raise ConfigError("completion_evidence.by_role must map configured roles to policies")
    if not isinstance(raw_policies, dict) or not raw_policies:
        raise ConfigError("completion_evidence.policies must declare at least one policy")
    policies: dict[str, CompletionPolicy] = {}
    for policy_id, table in raw_policies.items():
        where = f"completion_evidence.policies.{policy_id}"
        if not valid_policy_id(policy_id):
            raise ConfigError(f"{where} must be a valid policy identifier")
        keys(table, {"ordinary", "dropped"}, where)
        if set(table) != {"ordinary", "dropped"}:
            raise ConfigError(f"{where} must declare ordinary and dropped rules")
        ordinary = _completion_rule(table["ordinary"], f"{where}.ordinary")
        dropped = _completion_rule(table["dropped"], f"{where}.dropped")
        policies[policy_id] = CompletionPolicy(ordinary=ordinary, dropped=dropped)
    for policy in (default, *overrides.values()):
        if not isinstance(policy, str) or policy not in policies:
            raise ConfigError("completion_evidence requires a declared policy identifier")
    number(maximum, "completion_evidence.maximum_evidence_bytes",
           1, MAX_EVIDENCE_BYTES)
    if (not isinstance(reopen_roles, list)
            or any(not isinstance(role, str) or role not in roles for role in reopen_roles)
            or len(set(reopen_roles)) != len(reopen_roles)):
        raise ConfigError("completion_evidence.reopen_roles must list unique configured roles")
    return CompletionEvidence(default=default, maximum_evidence_bytes=maximum,
                              by_role=dict(overrides), reopen_roles=tuple(reopen_roles),
                              policies=policies)


def completion_case(status):
    return "dropped" if status == "dropped" else "ordinary"


def effective_provenance(previous_status, rule, maximum_bytes):
    return dict(vars(rule), required_keys=list(rule.required_keys), case=completion_case(previous_status),
                maximum_evidence_bytes=maximum_bytes)


def check_provenance(value, *, previous_status=None):
    """Check format and selection, never whether historical requirements were met."""
    if value is None:  # Explicitly unknown in externally regenerated history.
        return
    if isinstance(value, dict):
        rule = value.copy()
        case = rule.pop("case", None)
        budget = rule.pop("maximum_evidence_bytes", None)
        if (case in ("ordinary", "dropped")
                and (previous_status is None or case == completion_case(previous_status))
                and type(budget) is int and 1 <= budget <= MAX_EVIDENCE_BYTES
                and not rule_error(rule)):
            return
    raise Denied("Invalid completion_rule provenance")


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


def validate_inline(evidence, required_keys, maximum_bytes, policy_id):
    """Check deployment-declared inline keys; empty means inline is refused."""
    if not required_keys:
        if evidence is not None:
            raise Denied(f"{policy_id}: inline evidence is not accepted")
        return
    _check_object(evidence, maximum_bytes, f"{policy_id}: evidence")
    for key in required_keys:
        value = evidence.get(key)
        if not isinstance(value, str) or not value.strip():
            raise Denied(f"{policy_id}: evidence.{key} is required")


def validate_fields(record, *, previous_status=None):
    """Historical facts have format bounds, not a live policy allowlist."""
    if record["status"] != "done":
        if COMPLETION_FIELDS.intersection(record):
            raise Denied("Only done records carry completion policy and evidence")
        return
    if "completion_policy" not in record or "completion_evidence" not in record:
        raise Denied("Done requires completion_policy and completion_evidence")
    policy = record["completion_policy"]
    if not valid_policy_id(policy):
        raise Denied("Invalid completion_policy identifier")
    if record["completion_evidence"] is not None:
        _check_object(record["completion_evidence"], MAX_EVIDENCE_BYTES, "completion_evidence")
    if "completion_rule" not in record:
        raise Denied("Done requires completion_rule")
    check_provenance(record["completion_rule"], previous_status=previous_status)


def snapshot_completion(record):
    return record["status"] == "done" and record.get("snapshot_id") is not None


def requires_snapshot(record):
    """Whether the rule recorded on the completion required snapshot proof."""
    rule = record.get("completion_rule")
    return isinstance(rule, dict) and rule.get("require_snapshot") is True


#: Why an uncomputable projection decided nothing, and what ends it.

def _verification_refusal(policy, diagnostic):
    """Keep an unjudged snapshot distinct from one judged to lack verification.

    Emit only fixed wording, never receipt contents, paths, or arbitrary
    diagnostic text from a callback.
    """
    if isinstance(diagnostic, dict):
        from mizu import acceptance

        reason = acceptance.undecided(diagnostic)
        if reason is not None:
            return f"{policy}: Completion not decided: {reason}"
        cause = diagnostic.get("reason")
        if cause == "nonempty_cache_input":
            message = f"{policy}: Completion snapshot must have passing digest-bound verification: {cause}"
            if diagnostic.get("allow_nonempty_cache") is False:
                message += " (allow_nonempty_cache=false)"
            return message
    return f"{policy}: Completion snapshot must have passing digest-bound verification"


def _snapshot_proof(store, record, policy, rule, snapshot_id, delivery):
    if snapshot_id is None:
        raise Denied(f"{policy}: Completion requires a snapshot_id")
    snapshot = store.snapshots.get(snapshot_id)
    if snapshot["id"] != snapshot_id:
        raise Denied("Completion does not match its immutable snapshot")
    if rule.require_delivery:
        _check_delivery(store, delivery, snapshot["code_digest"])
    elif snapshot_id not in store.snapshots._history_ids():
        raise Denied("Completion snapshot must be retained published history")
    verification = snapshot.get("verification")
    if (rule.require_retained or not isinstance(verification, dict)
            or verification.get("source") == "retained_acceptance"
            or verification.get("passed") is not True
            or verification.get("code_digest") != snapshot["code_digest"]):
        if store.effective_verification_projection is None:
            verification, diagnostic = None, None
        else:
            verification, diagnostic = store.effective_verification_projection(snapshot)
        if (not isinstance(verification, dict) or verification.get("passed") is not True
                or verification.get("code_digest") != snapshot["code_digest"]):
            raise Denied(_verification_refusal(policy, diagnostic))
        if rule.require_retained and verification.get("source") != "retained_acceptance":
            raise Denied(f"{policy}: Completion requires independently retained acceptance")
        record["verification_scope"] = _retained_scope(store, verification, snapshot["code_digest"], snapshot_id)
    record.update(snapshot_id=snapshot_id, verification=verification,
                  delivered_tree=snapshot["code_digest"])


def attach(store, current, record, policy, contract, snapshot_id, evidence, binding_request):
    """Construct evidence under the caller's record and publication guards."""
    if record["status"] == "done":
        rule = contract.for_status(current["status"])
        case = "dropped correction" if current["status"] == "dropped" else "ordinary completion"
        if rule.require_holder and record["actor"] != current["holder"]:
            raise Denied(f"{policy}: {case} requires the current holder")
        reason = record["reason"]
        if rule.require_reason and (not isinstance(reason, str) or not reason.strip()):
            raise Denied(f"{policy}: {case} requires a nonempty reason")
        validate_inline(evidence, rule.required_keys, store.completion_evidence.maximum_evidence_bytes, policy)
        # Locked strict replay checks each binding against its immutable
        # manifest at introduction and forbids changes except rebind/reopen.
        delivery = current.get("delivery")
        if rule.require_delivery and (not delivery or rule.require_snapshot and snapshot_id != delivery["snapshot_id"]):
            raise Denied(f"{policy}: Completion requires a prior exact snapshot delivery binding")
        if rule.require_snapshot:
            _snapshot_proof(store, record, policy, rule, snapshot_id, delivery)
        elif snapshot_id is not None:
            raise Denied(f"{policy}: snapshot-related fields must be null")
        record.update(completion_policy=policy, completion_evidence=evidence,
                      completion_rule=effective_provenance(
                          current["status"], rule, store.completion_evidence.maximum_evidence_bytes))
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
    attached = any(record[key] is not None for key in PROOF_FIELDS)
    if record["status"] != "done":
        if attached:
            raise Denied("Only completed work items carry snapshot evidence")
        return
    if not attached:
        if requires_snapshot(record):
            raise Denied("Completion rule requires snapshot evidence")
        return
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
    validate_fields(item, previous_status=item.get("transition", {}).get("from"))
    row = {key: item.get(key) for key in ("snapshot_id", "delivered_tree")}
    if item["status"] == "done":
        row.update(completion_policy=item["completion_policy"], completion_rule=item["completion_rule"])
    if snapshot_completion(item):
        if not isinstance(row["snapshot_id"], str) or not DIGEST.fullmatch(row["snapshot_id"]):
            raise Denied("Closed done item lacks snapshot evidence")
        if (not isinstance(row["delivered_tree"], str)
                or not DIGEST.fullmatch(row["delivered_tree"])):
            raise Denied("Closed done item carries an invalid delivery tree")
    elif any(item.get(key) is not None for key in PROOF_FIELDS):
        raise Denied("Only completed work items carry snapshot evidence")
    elif item["status"] == "done" and requires_snapshot(item):
        raise Denied("Closed done item lacks snapshot evidence")
    return row
