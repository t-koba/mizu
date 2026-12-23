"""Shared schema and validation for development work queue records."""
from __future__ import annotations

import datetime as dt
import hashlib
import os
import re
import sys
from collections.abc import Mapping
from copy import deepcopy
from dataclasses import replace
from functools import cache
from pathlib import Path

# Operator scripts run directly from a checkout or a release tree.
SOURCE = str(Path(__file__).resolve().parents[2] / "src")
if SOURCE not in sys.path:
    sys.path.insert(0, SOURCE)

from mizu.errors import Denied, MizuError  # noqa: E402
from mizu.fs import canonical  # noqa: E402

from mizu_development.completion import validate_fields  # noqa: E402

QUEUE = "work"
WAIT_RESOLUTION_REASON = "mizu:wait-resolution-v1"
RESERVED_TRANSITION_REASONS = (WAIT_RESOLUTION_REASON,)
ERROR_CHARS = 600

# Queue record bounds restated here so record validation does not
# depend on product internals.
MAX_EVENT_BYTES = 131593
MAX_REVISIONS = 256
MAX_REOPEN_REV = 252
MAX_WAIT_BYTES = 4096
MAX_SMOKE_REFS = 64
MAX_TEXT = 4000
MAX_TITLE = 200

MESSAGE_ID = re.compile(r"[0-9a-f]{32}\Z")
ITEM_ID = re.compile(r"wi_[0-9a-f]{32}\Z")


def is_item_id(value) -> bool:
    return isinstance(value, str) and ITEM_ID.fullmatch(value) is not None
ROLE = re.compile(r"[a-z][a-z0-9_-]{0,62}\Z")
IDENTIFIER = re.compile(r"[a-z0-9][a-z0-9_-]{0,62}\Z")
PRINCIPAL = re.compile(r"(?:role:(?:\*|[a-z][a-z0-9_-]{0,62})|host|operator)\Z")
DIGEST = re.compile(r"[0-9a-f]{64}\Z")
SMOKE_ID = re.compile(r"[0-9a-f]{32}\Z")
STATUSES = frozenset({"open", "doing", "blocked", "done", "dropped"})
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


def selected_config(path: Path | None = None):
    from mizu.config import load
    from mizu.platform import default_config_file

    if path is None:
        configured = os.environ.get("MIZU_CONFIG")
        path = Path(configured) if configured else default_config_file()
    return load(path)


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


def _field_spec(field) -> dict:
    """Restate one parsed queue field as the declaration mapping validators read."""
    spec = {"type": field.type}
    if field.required:
        spec["required"] = True
    if field.max is not None:
        spec["max"] = field.max
    if field.min is not None:
        spec["min"] = field.min
    if field.values:
        spec["values"] = list(field.values)
    if field.item is not None:
        spec["item"] = _field_spec(field.item)
    if field.max_items:
        spec["max_items"] = field.max_items
    return spec


def _selected_path() -> str:
    from mizu.platform import default_config_file

    path = os.environ.get("MIZU_CONFIG")
    return str((Path(path) if path else default_config_file()).expanduser().resolve())


def schema_of(queues, name: str = QUEUE) -> dict:
    """One queue's declared schema, restated from parsed queue declarations."""
    queue = queues.get(name)
    if queue is None:
        raise ConversionError(f"{name} queue is not declared")
    schema = queue.fields
    if not isinstance(schema, Mapping):
        raise ConversionError(f"{name} queue schema is not a table")
    return {field: _field_spec(spec) for field, spec in schema.items()}


@cache
def _declared_queues(path: str):
    return selected_config(Path(path)).queues


def declared_queues(path: Path | str | None = None):
    """Queue declarations of one selected configuration, loaded once per path."""
    resolved = _selected_path() if path is None else str(Path(path).expanduser().resolve())
    return _declared_queues(resolved)


@cache
def _declared_schema(path: str) -> dict:
    return schema_of(_declared_queues(path))


def declaration(queues=None) -> dict:
    """The declared work queue schema of the selected configuration.

    Parsed once per resolved config path; callers get their own copy because
    another test or role may select a different configuration meanwhile.
    Callers that already hold a loaded configuration pass its queue
    declarations instead of selecting a path from the environment.
    """
    try:
        if queues is not None:
            return deepcopy(schema_of(queues))
        return deepcopy(_declared_schema(_selected_path()))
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
    if (not isinstance(value, str) or not 1 <= len(value) <= MAX_ORIGIN_CHARS
            or not value.strip() or "\x00" in value):
        raise ConversionError(
            "work-item origin is malformed; convert legacy JSON objects to strings externally")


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


def checked_completion_policy(status: str, record: dict | None, **selection) -> None:
    """Check recorded format only; live policy never gates replay."""
    if record is None:
        if status == "done":
            raise ConversionError("done completion has no digest-bound proof bundle")
        return None
    facts = dict(record, status=status)
    if status == "done":
        # Queue bundles omit null evidence.
        facts.setdefault("completion_evidence", None)
    try:
        validate_fields(facts, **selection)
    except Denied as exc:
        raise ConversionError(str(exc)) from exc


def chain_body(record: dict, item: str, rev: int, kind: str, schema: dict,
               *, payload: str | None = None, reason: str | None = None,
               status: str | None = None, terminal: bool = False,
               previous: dict | None = None, creator: str | None = None) -> dict:
    """Build one declared current body from a queue-shaped record, without guessing values."""
    body = {"kind": kind, "item": item, "rev": rev, "title": record["title"]}
    body["status"] = status if status is not None else record["status"]
    checked_completion_policy(body["status"], record, previous_status=previous.get("status") if previous else None)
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
    if kind == "transition":
        schema_version = record.get("delivery_schema")
        if type(schema_version) is not int or schema_version != 1:
            raise ConversionError("stored delivery schema is invalid")
        if "delivery" not in record:
            raise ConversionError("stored delivery schema has no binding field")
        previous_delivery = None
        if previous is not None:
            previous_kind = previous.get("kind")
            if previous_kind == "item":
                if "delivery_schema" in previous or "delivery" in previous:
                    raise ConversionError("work item seed carries a delivery schema")
            elif previous_kind in ("transition", "completion"):
                if "delivery_schema" not in previous or "delivery" not in previous:
                    raise ConversionError("stored predecessor is missing its delivery schema")
                previous_schema = previous["delivery_schema"]
                if type(previous_schema) is not int or previous_schema != 1:
                    raise ConversionError("stored predecessor delivery schema is invalid")
                previous_delivery = previous["delivery"]
                if previous_delivery is not None:
                    delivery_field(previous_delivery)
            else:
                raise ConversionError("stored predecessor has an invalid work kind")
        stored_delivery = record["delivery"]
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
            if binding_rev == rev and stored_delivery["scope_digest"] != queue_scope_digest(record.get("scope")):
                raise ConversionError("work delivery scope digest mismatch")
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
            bundle = {name: record[name] for name in (
                "verification", "delivered_tree", "verification_scope",
                "completion_policy", "completion_evidence",
            ) if record.get(name) is not None}
            has_delivery_schema = "delivery_schema" in record
            has_delivery = "delivery" in record
            if has_delivery_schema != has_delivery or (body["status"] == "done"
                                                        and not has_delivery_schema):
                raise ConversionError("stored completion delivery schema is missing or invalid")
            if has_delivery_schema:
                if type(record["delivery_schema"]) is not int or record["delivery_schema"] != 1:
                    raise ConversionError("stored completion delivery schema is invalid")
                if record["delivery"] is not None:
                    delivery_field(record["delivery"])
                bundle["delivery_schema"] = 1
                bundle["delivery"] = record["delivery"]
            if body["status"] == "done":
                bundle["completion_rule"] = record["completion_rule"]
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
