"""Writer's explicit work order: bounded atomic CAS over actionable IDs.

The plan records only the writer's ordered unique actionable work-item IDs
plus a bounded short rationale and the exact semantic input generation
reviewed. WorkItems stays authoritative for status, scope and evidence; no
field here duplicates them. Development policy captures the generation
once per opening so later arrivals are never treated as reviewed.
A change in the configured actionable-input set -- including a queue message
disappearing after acknowledgement -- is a semantic input-set change and
may legitimately make the next unit's order review_due; there is no
requirement to preserve current status across acknowledgements and no
ack-stable historical scan. A stored generation that differs from the
opening one reads ``review_due``; a missing file reads ``absent``; an
unreadable or malformed store reads ``unavailable`` (fail closed, never
empty/current). A valid plan only changes what the writer sees;
ready-work, admission and selection are untouched.
"""
from __future__ import annotations

import datetime
import json
import re
import stat
from pathlib import Path

from .errors import Denied, LimitExceeded
from .fs import canonical, identifier, now, safe_read, write_json
from mizu_development import work_review
from mizu_development.creation import ITEM_ID

#: Ordered plan IDs are bounded by the fixed maximum work-item page size.
MAX_WORK_ORDER_ITEMS = 100
#: Separate bounded rationale cap (short, operator-readable).
MAX_RATIONALE_CHARS = 1024
#: Stored record byte ceiling (envelope plus rationale, no item bodies).
MAX_WORK_ORDER_BYTES = 8192
#: Read statuses exposed in prompts and operator status.
STATUSES = frozenset({"absent", "current", "review_due", "unavailable"})

_SCHEMA = 2


def _directory(path: Path) -> bool:
    try:
        info = path.lstat()
    except FileNotFoundError:
        return False
    if (not stat.S_ISDIR(info.st_mode) or stat.S_ISLNK(info.st_mode)
            or getattr(info, "st_file_attributes", 0) & 0x400):
        raise Denied("Unsafe work-order directory")
    return True


def _root(project_root: Path) -> Path:
    return project_root / "work-order"


def _current_path(project_root: Path) -> Path:
    return _root(project_root) / "current.json"


def _validate_items(items) -> list:
    if not isinstance(items, list) or not 1 <= len(items) <= MAX_WORK_ORDER_ITEMS:
        raise Denied("Work order must list 1-100 work-item IDs")
    seen = set()
    for entry in items:
        if not isinstance(entry, str) or ITEM_ID.fullmatch(entry) is None:
            raise Denied("Invalid work-order item ID")
        if entry in seen:
            raise Denied("Duplicate work-order item ID")
        seen.add(entry)
    return list(items)


def _validate_rationale(value) -> str:
    if (not isinstance(value, str) or not 1 <= len(value) <= MAX_RATIONALE_CHARS
            or not value.strip() or "\x00" in value):
        raise Denied("Work-order rationale must be 1-1024 nonblank characters")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise Denied("Work-order rationale must be valid UTF-8") from exc
    return value


def _validate_rev(value) -> int:
    if type(value) is not int or value < 0:
        raise Denied("Work-order revision must be a non-negative integer")
    return value


def _validate_run(value) -> str:
    if not isinstance(value, str) or re.fullmatch(r"[0-9a-f]{32}", value) is None:
        raise Denied("Invalid work-order run ID")
    return value


_SCHEMA_ONE_FIELDS = frozenset({"schema", "rev", "generation", "items", "rationale",
                                 "actor", "updated_at"})
_SCHEMA_TWO_FIELDS = _SCHEMA_ONE_FIELDS | {"run"}


def _validate_record(record: dict, schema: int) -> dict:
    if (type(record.get("schema")) is not int or record["schema"] != schema
            or set(record) != (_SCHEMA_ONE_FIELDS if schema == 1 else _SCHEMA_TWO_FIELDS)
            or type(record["rev"]) is not int or record["rev"] < 1):
        raise Denied("Invalid work-order record")
    if schema == _SCHEMA:
        _validate_run(record["run"])
    identifier(record["actor"])
    _validate_items(record["items"])
    _validate_rationale(record["rationale"])
    work_review.validate_generation(record["generation"])
    updated_at = record["updated_at"]
    if not isinstance(updated_at, str):
        raise Denied("Invalid work-order timestamp")
    try:
        parsed = datetime.datetime.fromisoformat(updated_at)
    except ValueError as exc:
        raise Denied("Invalid work-order timestamp") from exc
    if parsed.tzinfo is None:
        raise Denied("Invalid work-order timestamp")
    if len(canonical(record)) > MAX_WORK_ORDER_BYTES:
        raise Denied("Work-order record exceeds bound")
    return record


def _read_canonical(project_root: Path, name: str) -> dict:
    raw = safe_read(project_root, name, MAX_WORK_ORDER_BYTES)
    try:
        record = json.loads(raw.decode("utf-8"))
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise Denied("Invalid work-order record") from exc
    try:
        if not isinstance(record, dict) or canonical(record) != raw:
            raise Denied("Noncanonical work-order record")
    except (TypeError, ValueError, UnicodeError, RecursionError) as exc:
        raise Denied("Invalid work-order record") from exc
    return record


def _read_record(project_root: Path, name: str) -> dict:
    """Read one canonical current schema-2 record; schema 1 is unavailable."""
    return _validate_record(_read_canonical(project_root, name), _SCHEMA)


def _read_stored(project_root: Path) -> dict:
    """Read only the canonical current record; legacy audit files are inert."""
    absent = {"status": "absent", "rev": 0, "record": None}
    try:
        if not _directory(_root(project_root)):
            return absent
        try:
            _current_path(project_root).lstat()
        except FileNotFoundError:
            return absent
        record = _read_record(project_root, "work-order/current.json")
        return {"status": "current", "rev": record["rev"], "record": record}
    except (OSError, ValueError, TypeError, KeyError, UnicodeError, RecursionError,
            Denied, LimitExceeded):
        return {"status": "unavailable", "rev": None, "record": None}


def projection_for(context) -> dict | None:
    """Prompt projection for the owning role; None when the grant is absent.

    Returns ``{"status", "rev", "generation", "items", "rationale", "actor",
    "updated_at", "opening_generation"}`` on ``current``/``review_due``
    (bounded), and ``opening_generation`` on ``absent``. Corrupt state reads
    ``unavailable``, never empty/current. Never raises for prompt use.
    """
    try:
        caps = set(getattr(context.role, "capabilities", ()))
    except Exception:
        return {"status": "unavailable", "rev": None, "generation": None}
    if "work_order" not in caps:
        return None
    try:
        opening = work_review.frozen_generation(context)
    except Exception:
        opening = None
    try:
        stored = _read_stored(context.project.root)
    except Exception:
        return {"status": "unavailable", "rev": None, "generation": None}
    if opening is None:
        return {"status": "unavailable", "rev": None, "generation": None}
    if stored["status"] == "absent":
        return {"status": "absent", "rev": 0, "generation": None,
                "opening_generation": opening}
    if stored["status"] != "current":
        return {"status": "unavailable", "rev": None, "generation": None}
    record = stored["record"]
    if record["generation"] == opening:
        return {"status": "current", "rev": record["rev"], "generation": record["generation"],
                "items": list(record["items"]), "rationale": record["rationale"],
                "actor": record["actor"], "updated_at": record["updated_at"],
                "opening_generation": opening}
    return {"status": "review_due", "rev": record["rev"], "generation": record["generation"],
            "items": list(record["items"]), "rationale": record["rationale"],
            "actor": record["actor"], "updated_at": record["updated_at"],
            "opening_generation": opening}


def status_for_project(project, *, role_name: str | None = None) -> dict:
    """Operator-readable freshness; never writes or refreshes the plan."""
    try:
        stored = _read_stored(project.root)
    except Exception:
        return {"status": "unavailable", "rev": None, "generation": None}
    if stored["status"] == "absent":
        return {"status": "absent", "rev": 0, "generation": None}
    if stored["status"] == "unavailable":
        return {"status": "unavailable", "rev": None, "generation": None}
    record = stored["record"]
    owner = record
    candidate = None
    try:
        roles = getattr(project, "roles", [])
        config_roles = getattr(getattr(project, "config", None), "roles", {})
        if isinstance(owner.get("actor"), str) and owner["actor"] in roles \
                and "work_order" in tuple(getattr(config_roles.get(owner["actor"]), "capabilities", ())):
            candidate = owner["actor"]
        else:
            for name in roles:
                role = config_roles.get(name)
                if role is not None and "work_order" in tuple(getattr(role, "capabilities", ())):
                    candidate = name
                    break
    except Exception:
        candidate = None
    if candidate is None:
        return {"status": "unavailable", "rev": None, "generation": None}
    try:
        role = project.config.roles[candidate]
        current = work_review.fresh_generation(project, role)
    except Exception:
        return {"status": "unavailable", "rev": None, "generation": None}
    if record["generation"] == current:
        return {"status": "current", "rev": record["rev"], "generation": record["generation"],
                "items": list(record["items"]), "rationale": record["rationale"],
                "actor": record["actor"], "updated_at": record["updated_at"]}
    return {"status": "review_due", "rev": record["rev"], "generation": record["generation"],
            "items": list(record["items"]), "rationale": record["rationale"],
            "actor": record["actor"], "updated_at": record["updated_at"],
            "current_generation": current}


def write_plan(project, *, actor: str, run: str, items, rationale: str,
               expected_rev: int, expected_generation: str,
               opening_generation: str | None) -> dict:
    """Replace one complete current record under the revision/generation CAS.

    ``actor`` and ``run`` are runtime-supplied, never caller-supplied.
    ``expected_rev`` is the stored rev (0 when absent); the expected generation
    must equal the frozen unit-opening generation. No recovery or retry occurs.
    Return the complete committed record for the authoring run's audit receipt.
    """
    identifier(actor)
    _validate_run(run)
    items = _validate_items(items)
    rationale = _validate_rationale(rationale)
    _validate_rev(expected_rev)
    work_review.validate_generation(expected_generation)
    if opening_generation is None:
        raise Denied("Stale work-order review; re-read before recording")
    work_review.validate_generation(opening_generation)
    from .fs import lock as _lock
    with _lock(project.root / "locks" / "records.lock"):
        stored = _read_stored(project.root)
        if stored["status"] == "unavailable":
            raise Denied("Work order is unavailable")
        current_rev = stored["rev"]
        if expected_rev != current_rev:
            raise Denied("Stale work order; re-read before recording")
        if expected_generation != opening_generation:
            raise Denied("Stale work-order review; re-read before recording")
        # Actionability is judged against the live ledger under the same lock.
        try:
            published = project.snapshots.get()
        except Exception as exc:
            raise Denied("Work-order snapshot is unavailable") from exc
        for item_id in items:
            try:
                if not work_review.plan_eligible(project.work_items, actor, item_id, published):
                    raise Denied(f"Work-order item is not actionable: {item_id}")
            except Denied:
                raise
            except Exception as exc:
                raise Denied("Work-order item is unavailable") from exc
        new_rev = current_rev + 1
        record = {"schema": _SCHEMA, "rev": new_rev, "generation": expected_generation,
                  "items": list(items), "rationale": rationale, "actor": actor,
                  "updated_at": now(), "run": run}
        if len(canonical(record)) > MAX_WORK_ORDER_BYTES:
            raise LimitExceeded("Work order exceeds byte bound")
        root = _root(project.root)
        try:
            if not _directory(root):
                root.mkdir(parents=True, exist_ok=True)
            write_json(_current_path(project.root), record)
        except OSError as exc:
            raise Denied("Work order is unavailable") from exc
        return record


def migrate(project, *, run: str) -> dict:
    """Upgrade one canonical schema-1 current record to schema 2 under lock.

    ``run`` is the runtime-supplied identity of this migration run, never
    inferred from the schema-1 record. A valid schema-2 record or absent file
    is a no-op. Malformed or unsupported current data fails closed without
    changing bytes. Returns ``{"status", "rev", "record"}`` where status is
    ``"migrated"``, ``"current"`` or ``"absent"``.
    """
    _validate_run(run)
    from .fs import lock as _lock
    with _lock(project.root / "locks" / "records.lock"):
        root = _root(project.root)
        if not _directory(root):
            return {"status": "absent", "rev": 0, "record": None}
        path = _current_path(project.root)
        try:
            path.lstat()
        except FileNotFoundError:
            return {"status": "absent", "rev": 0, "record": None}
        record = _read_canonical(project.root, "work-order/current.json")
        schema = record.get("schema")
        if type(schema) is not int or schema not in (1, _SCHEMA):
            raise Denied("Invalid work-order record")
        if schema == _SCHEMA:
            _validate_record(record, _SCHEMA)
            return {"status": "current", "rev": record["rev"], "record": record}
        old = _validate_record(record, 1)
        migrated = {
            "schema": _SCHEMA, "rev": old["rev"] + 1,
            "generation": old["generation"], "items": list(old["items"]),
            "rationale": old["rationale"], "actor": old["actor"],
            "updated_at": old["updated_at"], "run": run,
        }
        if len(canonical(migrated)) > MAX_WORK_ORDER_BYTES:
            raise LimitExceeded("Work order exceeds byte bound")
        try:
            write_json(path, migrated)
        except OSError as exc:
            raise Denied("Work order is unavailable") from exc
        return {"status": "migrated", "rev": migrated["rev"], "record": migrated}
