"""Shared schema, identities and validation for development work queue records."""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import re
import sys
import tomllib
from dataclasses import replace
from pathlib import Path

# Operator scripts run directly from a checkout or a release tree.
SOURCE = str(Path(__file__).resolve().parents[2] / "src")
if SOURCE not in sys.path:
    sys.path.insert(0, SOURCE)

from mizu.errors import MizuError  # noqa: E402
from mizu.fs import canonical  # noqa: E402
from mizu.kernel.queues import MAX_REFS  # noqa: E402

if __package__:
    from . import work_completion_evidence as completion
else:
    import work_completion_evidence as completion

QUEUE = "work"
SCHEMA_FILE = Path(__file__).resolve().parent / "queues.toml"
INVENTORY_TAG = "work-item-conversion-v2"
CHAIN_TAG = "work-item-chain-conversion-v2"
RESOLVED_CHAIN_TAG = "work-item-chain-conversion-v3"
SMOKE_CHAIN_TAG = "work-item-chain-conversion-v4"
CREATED_CHAIN_TAG = "work-item-chain-conversion-v5"
CHAIN_SEAL_TAG = "work-item-chain-seal-v1"
CHAIN_SEAL_REASON = "chain-seal-v1"
WAIT_RESOLUTION_REASON = "mizu:wait-resolution-v1"
RESERVED_TRANSITION_REASONS = (WAIT_RESOLUTION_REASON, CHAIN_SEAL_REASON)
ERROR_CHARS = 600

# Queue record bounds restated here so record validation does not
# depend on product internals.
MAX_EVENT_BYTES = 131593
MAX_REVISIONS = 256
MAX_REOPEN_REV = 252
# Two source revisions per challenge bound tuples inside the declared seal body.
MAX_REOPEN_EVENTS = MAX_REVISIONS // 2
MAX_WAIT_BYTES = 4096
MAX_SMOKE_REFS = 64
MAX_TEXT = 4000
MAX_TITLE = 200

MESSAGE_ID = re.compile(r"[0-9a-f]{32}\Z")
ITEM_ID = re.compile(r"wi_[0-9a-f]{32}\Z")
ROLE = re.compile(r"[a-z][a-z0-9_-]{0,62}\Z")
IDENTIFIER = re.compile(r"[a-z0-9][a-z0-9_-]{0,62}\Z")
PRINCIPAL = re.compile(r"(?:role:(?:\*|[a-z][a-z0-9_-]{0,62})|host|operator)\Z")
DIGEST = re.compile(r"[0-9a-f]{64}\Z")
SMOKE_ID = re.compile(r"[0-9a-f]{32}\Z")
STATUSES = frozenset({"open", "doing", "blocked", "done", "dropped"})
CHAIN_EVENT_KINDS = frozenset({"item", "transition", "wait", "completion"})
MAX_ORIGIN_CHARS = 512
MAX_ORIGIN_MESSAGE_CHARS = 4096
MAX_SCOPE_CHARS = 4000

SEED_KEYS = frozenset({"id", "title", "origin", "status", "rev", "holder",
                       "created_at", "updated_at"})
SEED_OPTIONAL = frozenset({"description", "scope", "smoke_refs"})


class ConversionError(Exception):
    """A bounded, fail-closed refusal; no event is guessed or partially written."""


def bounded(text: str) -> str:
    text = " ".join(str(text).split())
    return text if len(text) <= ERROR_CHARS else text[:ERROR_CHARS] + "..."


def marked(root):
    try:
        (root / "smoke-ownership.json").lstat()
    except FileNotFoundError:
        return False
    except OSError:
        raise ConversionError("cannot establish smoke ownership") from None
    return True


def check_work_policy(root, actual, rehearsal, *, ownership=False, activate=False):
    """Pre-marker scans accept either exact policy; handoff requires worker only."""
    if not activate and not marked(root) and (not ownership or actual == rehearsal):
        return
    expected = replace(rehearsal, write=("role:worker",), generic_write=False,
                       remove=(), replace=())
    if actual != expected:
        raise ValueError("unexpected work queue declaration")


def selected_config():
    from mizu.config import load
    from mizu.platform import default_config_file

    path = os.environ.get("MIZU_CONFIG")
    return load(Path(path) if path else default_config_file())


def configured_project_root(name: str) -> Path:
    """Resolve the project under the selected configuration."""
    try:
        config = selected_config()
        root = (config.data / "projects" / name).resolve(strict=True)
        if not root.is_dir():
            raise OSError("configured project root is not a directory")
        return root
    except (MizuError, OSError, RuntimeError, ValueError, TypeError,
            KeyError, AttributeError):
        raise ConversionError("cannot resolve the configured project root") from None


def bind_project_root(supplied: Path, name: str) -> Path:
    """Require the supplied directory to match the configured project."""
    if not isinstance(name, str) or not IDENTIFIER.fullmatch(name):
        raise ConversionError("invalid project name")
    try:
        if supplied.is_symlink():
            raise OSError("supplied project root is a symlink")
        root = supplied.resolve(strict=True)
        if not root.is_dir():
            raise OSError("supplied project root is not a directory")
    except (OSError, RuntimeError):
        raise ConversionError("cannot resolve the supplied project root") from None
    if root != configured_project_root(name):
        raise ConversionError("supplied project root does not match configured project root")
    return root


def reject_constant(value: str):
    raise ValueError("non-finite JSON constant")


def declaration() -> dict:
    try:
        raw = tomllib.loads(SCHEMA_FILE.read_text(encoding="utf-8"))
        schema = raw["queues"][QUEUE]["schema"]
        if not isinstance(schema, dict):
            raise ConversionError("work queue schema is not a table")
        return schema
    except (OSError, ValueError, TypeError, KeyError) as exc:
        raise ConversionError("cannot read work queue schema: " + bounded(exc)) from exc


def validate(value: object, spec: dict, where: str) -> None:
    """Enforce the declared shape of one emitted field, using its own bounds."""
    kind = spec.get("type")
    if kind == "instant":
        timestamp(value, where)
        return
    if value is None:
        if spec.get("required"):
            raise ConversionError(f"{where} is required")
        return
    if kind == "string":
        if not isinstance(value, str) or len(value) > spec.get("max", 1 << 20):
            raise ConversionError(f"{where} exceeds its declared string bound")
        if spec.get("values") and value not in spec["values"]:
            raise ConversionError(f"{where} has a value outside the declaration")
    elif kind == "integer":
        if (type(value) is not int or (spec.get("min") is not None and value < spec["min"])
                or (spec.get("max") is not None and value > spec["max"])):
            raise ConversionError(f"{where} is outside its declared integer bound")
    elif kind == "digest":
        if not isinstance(value, str) or not DIGEST.fullmatch(value):
            raise ConversionError(f"{where} is not a declared digest")
    elif kind == "principal":
        if not isinstance(value, str) or not PRINCIPAL.fullmatch(value):
            raise ConversionError(f"{where} is not a declared principal")
    elif kind == "list":
        item_spec = spec.get("item")
        if not isinstance(value, list) or len(value) > spec.get("max_items", 0) or not isinstance(item_spec, dict):
            raise ConversionError(f"{where} exceeds its declared list bound")
        for index, entry in enumerate(value):
            validate(entry, item_spec, f"{where}[{index}]")
    else:
        raise ConversionError(f"{where} has an unsupported declared type")


def declared(schema: dict, name: str) -> dict:
    spec = schema.get(name)
    if not isinstance(spec, dict):
        raise ConversionError(f"{name} is not declared in the work queue")
    return spec


def _identity(tag: str, item: str, rev: object, kind: object) -> str:
    seed = json.dumps([tag, item, rev, kind], separators=(",", ":"),
                      ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(seed).hexdigest()[:32]


def inventory_id(body: dict, refs: list[str]) -> str:
    return hashlib.sha256(canonical([INVENTORY_TAG, body, refs])).hexdigest()[:32]


def is_inventory(body: dict, identifier: str, refs: object) -> bool:
    """Identify an inventory envelope independently of its author."""
    item, rev, status = body.get("item"), body.get("rev"), body.get("status")
    if (body.get("kind") != "item" or not isinstance(item, str) or not ITEM_ID.fullmatch(item)
            or type(rev) is not int or not 1 <= rev <= MAX_REVISIONS
            or not isinstance(status, str) or status not in STATUSES):
        return False
    if identifier == _identity("work-item-conversion-v1", item, rev, status):
        raise ConversionError("retired work-item-conversion-v1 inventory id")
    if (not isinstance(body.get("title"), str) or not isinstance(refs, list) or len(refs) > MAX_REFS
            or any(not isinstance(ref, str) or not MESSAGE_ID.fullmatch(ref) for ref in refs)):
        return False
    return identifier == inventory_id(body, refs)


def chain_message_id(item: str, rev: int, kind: str) -> str:
    return _identity(CHAIN_TAG, item, rev, kind)


def chain_message_id_v3(item: str, rev: int, kind: str) -> str:
    """Use fresh identities when proof-bearing resolution bodies are added."""
    return _identity(RESOLVED_CHAIN_TAG, item, rev, kind)


def chain_message_id_v4(item: str, rev: int, kind: str) -> str:
    """Use fresh identities when smoke-reference bodies are added."""
    return _identity(SMOKE_CHAIN_TAG, item, rev, kind)


def chain_message_id_v5(item: str, rev: int, kind: str) -> str:
    """Use a fresh generation for chains carrying the source creation time."""
    return _identity(CREATED_CHAIN_TAG, item, rev, kind)


def chain_event_version(item: str, rev: int, kind: str, identifier: str) -> int:
    """Classify deterministic chain events independently of their author."""
    if kind in CHAIN_EVENT_KINDS:
        if identifier == _identity("work-item-chain-conversion-v1", item, rev, kind):
            raise ConversionError("retired work-item-chain-conversion-v1 chain id")
        for version, identify in ((5, chain_message_id_v5), (4, chain_message_id_v4),
                                  (3, chain_message_id_v3), (2, chain_message_id)):
            if identifier == identify(item, rev, kind):
                return version
    return 0


def chain_manifest(messages: list[dict], reopens: list[list] | None = None,
                   native_digest: str | None = None) -> dict:
    """Commit to converted events and any audited reopen markers."""
    events = [{"id": row["id"], "body": row["body"], "refs": row.get("refs", [])}
              for row in messages]
    last = events[-1]["id"] if events else ""
    metadata = {}
    version = 1
    if reopens:
        if len(reopens) > MAX_REOPEN_EVENTS:
            raise ConversionError("completion reopen manifest exceeds its event bound")
        metadata["reopens"] = reopens
        version = 2
    if native_digest is not None:
        metadata["native_digest"] = native_digest
        version = 3
    material = dict(events=events, **metadata) if metadata else events
    return {"version": version, "count": len(events), "last": last,
            "digest": hashlib.sha256(canonical(material)).hexdigest(), **metadata}


def chain_seal_id(item: str, count: int, digest: str) -> str:
    return _identity(CHAIN_SEAL_TAG, item, count, digest)


def text_field(value: object, where: str, *, limit: int = MAX_TEXT) -> str:
    if (not isinstance(value, str) or not 1 <= len(value) <= limit
            or not value.strip() or "\x00" in value):
        raise ConversionError(f"{where} is not full bounded text")
    return value


def timestamp(value: object, where: str) -> dt.datetime:
    if not isinstance(value, str) or len(value) > 64:  # Declared instant bound.
        raise ConversionError(f"{where} is not a timestamp")
    try:
        moment = dt.datetime.fromisoformat(value)
    except (ValueError, OverflowError):
        raise ConversionError(f"{where} is not a timestamp") from None
    if moment.tzinfo is None or moment.utcoffset() is None:
        raise ConversionError(f"{where} is not an aware timestamp")
    return moment


def delivery_field(value: object) -> None:
    """One canonical queue binding shape for transitions and proofs."""
    if not isinstance(value, dict) or set(value) != {"snapshot_id", "code_digest", "scope_digest", "binding_rev"}:
        raise ConversionError("work delivery binding has an unexpected shape")
    if not all(isinstance(value[k], str) and DIGEST.fullmatch(value[k])
               for k in ("snapshot_id", "code_digest")):
        raise ConversionError("work delivery snapshot binding is invalid")
    scope_digest = value["scope_digest"]
    if scope_digest is not None and (not isinstance(scope_digest, str) or not DIGEST.fullmatch(scope_digest)):
        raise ConversionError("work delivery scope binding is invalid")
    if type(value["binding_rev"]) is not int or not 1 <= value["binding_rev"] <= MAX_REVISIONS:
        raise ConversionError("work delivery binding revision is invalid")


def queue_scope_digest(scope: object) -> str | None:
    """SHA-256 over the canonical scope, or None when there is no scope."""
    if scope is None:
        return None
    return hashlib.sha256(canonical(scope)).hexdigest()


def scope_field(value: object) -> None:
    """Validate one source-compatible work-item scope string."""
    if (not isinstance(value, str) or not 1 <= len(value) <= MAX_SCOPE_CHARS
            or not value.strip() or "\x00" in value):
        raise ConversionError("work-item scope is malformed")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        raise ConversionError("work-item scope is malformed") from None


def origin_field(value: object) -> None:
    if value is None:
        return
    if isinstance(value, str):
        if not 1 <= len(value) <= MAX_ORIGIN_CHARS or not value.strip() or "\x00" in value:
            raise ConversionError("work-item origin is malformed")
        return
    if isinstance(value, dict):
        try:
            if len(canonical(value)) <= MAX_ORIGIN_CHARS:
                return
        except (ValueError, TypeError, RecursionError):
            pass
    raise ConversionError("work-item origin is malformed")


def smoke_refs_field(value: object, where: str = "work-item smoke_refs") -> None:
    if (not isinstance(value, list) or len(value) > MAX_SMOKE_REFS
            or any(not isinstance(ref, str) or not SMOKE_ID.fullmatch(ref) for ref in value)
            or len(set(value)) != len(value)):
        raise ConversionError(f"{where} are malformed")


def wait_field(value: object) -> None:
    if not isinstance(value, dict) or not isinstance(value.get("kind"), str) or not value["kind"].strip():
        raise ConversionError("work-item wait is malformed")
    if "smoke_refs" in value:
        smoke_refs_field(value["smoke_refs"], "work-item wait smoke_refs")
    try:
        size = len(canonical(value))
    except (ValueError, TypeError, RecursionError):
        raise ConversionError("work-item wait is malformed") from None
    if size > MAX_WAIT_BYTES:
        raise ConversionError("work-item wait exceeds its byte bound")


def validate_seed(seed: object, item: str) -> dict:
    """Validate a current direct creation record; native imports are not accepted."""
    if not isinstance(seed, dict):
        raise ConversionError("creation record has no work item")
    keys = frozenset(seed)
    allowed = SEED_KEYS | SEED_OPTIONAL
    if not SEED_KEYS <= keys or not keys <= allowed:
        raise ConversionError("creation record has an unexpected work-item shape")
    if seed["id"] != item or not ITEM_ID.fullmatch(item):
        raise ConversionError("creation record item identity is invalid")
    if type(seed["rev"]) is not int or seed["rev"] != 1:
        raise ConversionError("creation record revision is invalid")
    if seed["status"] != "open":
        raise ConversionError("creation record status is invalid")
    if seed["holder"] is not None:
        raise ConversionError("creation record holder must be null")
    if not isinstance(seed["title"], str) or not 1 <= len(seed["title"]) <= MAX_TITLE:
        raise ConversionError("creation record title is invalid")
    if "description" in seed:
        text_field(seed["description"], "creation record description")
    if "scope" in seed:
        text_field(seed["scope"], "creation record scope")
    if "smoke_refs" in seed:
        smoke_refs_field(seed["smoke_refs"], "creation record smoke_refs")
    origin_field(seed["origin"])
    timestamp(seed["created_at"], "creation record created_at")
    if seed["updated_at"] != seed["created_at"]:
        raise ConversionError("creation record timestamps disagree")
    return seed


def checked_completion_policy(status: str, record: dict | None) -> str | None:
    if status != "done":
        if record is not None and {"completion_policy", "completion_evidence"}.intersection(record):
            raise ConversionError("only done completions carry completion policy and evidence")
        return None
    if record is None:
        raise ConversionError("done completion has no digest-bound proof bundle")
    evidence = record.get("completion_evidence")
    try:
        policy = completion.recorded_policy(record)
        if policy == completion.HOLDER_ATTESTATION:
            completion.validate_attestation(evidence)
        elif evidence is not None:
            raise ConversionError(f"{policy}: inline evidence is not accepted")
    except completion.CompletionEvidenceError as exc:
        raise ConversionError(str(exc)) from exc
    return policy


def chain_body(record: dict, item: str, rev: int, kind: str, schema: dict,
               *, payload: str | None = None, reason: str | None = None,
               status: str | None = None, terminal: bool = False,
               previous: dict | None = None, creator: str | None = None) -> dict:
    """Build one declared current body from a queue-shaped record, without guessing values."""
    body = {"kind": kind, "item": item, "rev": rev, "title": record["title"]}
    body["status"] = status if status is not None else record["status"]
    policy = checked_completion_policy(body["status"], record)
    if kind == "item":
        if creator is not None:
            if not isinstance(creator, str) or not IDENTIFIER.fullmatch(creator):
                raise ConversionError("stored item creator is invalid")
            body["creator"] = creator
    if payload is not None:
        body["body"] = payload
    elif "description" in record:
        body["body"] = record["description"]
    if "scope" in record and record["scope"] is not None:
        body["scope"] = record["scope"]
    if kind == "item" and record.get("origin") is not None:
        encoded = canonical(record["origin"]).decode("utf-8")
        if len(encoded) > MAX_ORIGIN_MESSAGE_CHARS:
            raise ConversionError("work-item origin exceeds its declared field")
        body["origin"] = encoded
    if kind in {"item", "transition"} and "smoke_refs" in record:
        smoke_refs_field(record["smoke_refs"], "stored work-item smoke_refs")
        body["smoke_refs"] = record["smoke_refs"]
    if kind == "transition" and "wait_resolution" in record:
        body["reason"] = WAIT_RESOLUTION_REASON
    elif reason is not None:
        body["reason"] = reason
    elif record.get("reason") is not None:
        body["reason"] = record["reason"]
    if (kind == "transition" and previous is not None
            and "delivery_schema" in previous and "delivery_schema" not in record):
        raise ConversionError("stored delivery schema was removed")
    if kind == "transition" and "delivery_schema" in record:
        schema_version = record["delivery_schema"]
        if schema_version != 1 or type(schema_version) is not int:
            raise ConversionError("stored delivery schema is invalid")
        if "delivery" not in record:
            raise ConversionError("stored delivery schema has no binding field")
        stored_delivery = record["delivery"]
        previous_delivery = (previous.get("delivery")
                             if previous is not None
                             and "delivery_schema" in previous else None)
        if stored_delivery is None:
            if previous_delivery is not None and "reopen" not in record:
                raise ConversionError("stored delivery binding was cleared without completion reopen")
        else:
            delivery_field(stored_delivery)
            binding_rev = stored_delivery["binding_rev"]
            if binding_rev > rev:
                raise ConversionError("stored delivery binding revision is invalid")
            if previous is not None:
                if stored_delivery == previous_delivery:
                    if binding_rev >= rev:
                        raise ConversionError("stored delivery binding revision is invalid")
                elif (binding_rev != rev or previous["status"] != "doing"
                      or record["status"] != "doing"):
                    raise ConversionError("stored delivery binding revision is invalid")
            # Later scope changes never rebind an existing delivery.
            if binding_rev == rev and stored_delivery["scope_digest"] != queue_scope_digest(record.get("scope")):
                raise ConversionError("work delivery scope digest mismatch")
        if policy == completion.VERIFIED_SNAPSHOT and stored_delivery is None:
            raise ConversionError("stored delivery binding is missing")
        # A carried object is preserved exactly as history with its
        # binding-revision digest unchanged; a verified completion still
        # requires a binding. Scope never gates completion.
        try:
            encoded_delivery = canonical(stored_delivery)
        except (ValueError, TypeError, RecursionError, UnicodeError) as exc:
            raise ConversionError("work delivery cannot be encoded: " + bounded(exc)) from exc
        if len(encoded_delivery) > 1024:
            raise ConversionError("work delivery exceeds its declared bound")
        body["delivery_schema"] = 1
        body["delivery"] = encoded_delivery.decode("utf-8")
    holder = record.get("holder")
    if not terminal and isinstance(holder, str) and ROLE.fullmatch(holder):
        body["holder"] = "role:" + holder
    # Retirement projects a terminal state with snapshot and proof fields
    # cleared; its completion must not inherit them from the last revision.
    if not terminal:
        if record.get("snapshot_id") is not None:
            body["snapshot"] = record["snapshot_id"]
        if "checks" in record and record["checks"] is not None:
            body["checks"] = record["checks"]
        bundle = None
        if kind == "transition" and "wait_resolution" in record:
            resolution = record["wait_resolution"]
            bundle = {name: resolution[name] for name in ("wait_rev", "wait_digest", "evidence")}
        elif kind == "completion":
            if record.get("delivery") is not None:
                delivery_field(record["delivery"])
            bundle = {name: record[name] for name in (
                "verification", "delivered_tree", "delivery", "delivery_schema",
                "verification_scope", "completion_policy", "completion_evidence",
            ) if record.get(name) is not None}
        if bundle is not None:
            try:
                encoded = canonical(bundle)
            except (ValueError, TypeError, RecursionError, UnicodeError) as exc:
                raise ConversionError("work proof bundle cannot be encoded: "
                                      + bounded(exc)) from exc
            # Completion bundles include more than the bounded evidence object;
            # both bundle forms fit the durable source event ceiling.
            if len(encoded) > MAX_EVENT_BYTES:
                raise ConversionError("work proof bundle exceeds its byte bound")
            body["proof"] = hashlib.sha256(encoded).hexdigest()
            body["proof_bundle"] = encoded.decode("utf-8")

    if "scope" in body:
        scope_field(body["scope"])
    unknown = set(body) - set(schema)
    if unknown:
        raise ConversionError("undeclared work fields: " + ", ".join(sorted(unknown)))
    for name, value in body.items():
        validate(value, declared(schema, name), name)
    return body


def integer(value: object, low: int, high: int, where: str) -> int:
    if type(value) is not int or not low <= value <= high:
        raise ConversionError(f"{where} must be an integer from {low} to {high}")
    return value
