"""One-shot delivery of requested CI run conclusions to their requester.

A request record is identified by publication, SHA, workflow set and
attempt; the role that made it is not part of that identity, and the
records live under the shared ci-requests evidence root. This module keeps
a bounded per-role list of identities registered before provider dispatch,
so an opening can report a concluded run once - naming the publication it ran on, its
workflow and how far the branch moved since - and then remove it.

The list is a courtesy record, never authority: an entry that is missing,
damaged or overflowed hides a conclusion and settles nothing, and the
oldest entry is dropped first. A different role may reconcile a refusal, so
registration, refusal cleanup and opening settlement share the request lock.
"""
from __future__ import annotations

from mizu.errors import Denied, MizuError
from mizu_development.vcs import check_branch
from .ci_dispatch import validate_ci_request
from mizu.fs import identifier, is_digest, lock, read_json, write_json

CONCLUSIONS_VERSION = 1
#: Most identities one role keeps pending; the oldest is dropped first.
MAX_PENDING = 8

# Eight 64-hex request IDs plus the versioned JSON envelope.
MAX_PENDING_BYTES = 1024
_MISSING = object()


def _path(project, role_name):
    return project.root / f"vcs-ci-conclusions-{identifier(role_name)}.json"


def read_pending(project, role_name) -> list:
    """Only absence establishes an empty record for registration or recovery."""
    try:
        raw = read_json(_path(project, role_name), _MISSING, max_bytes=MAX_PENDING_BYTES)
    except (MizuError, OSError, ValueError, RecursionError) as exc:
        raise Denied("Cannot read CI conclusion requester record") from exc
    if raw is _MISSING:
        return []
    if not isinstance(raw, dict) or set(raw) != {"version", "pending"}:
        raise Denied("Malformed CI conclusion requester record")
    version = raw["version"]
    if type(version) is not int or version != CONCLUSIONS_VERSION:
        found = version if type(version) is int else type(version).__name__
        raise Denied(f"CI conclusion requester version {found}; expected {CONCLUSIONS_VERSION}")
    pending = raw["pending"]
    if (not isinstance(pending, list) or not 1 <= len(pending) <= MAX_PENDING
            or not all(map(is_digest, pending)) or len(set(pending)) != len(pending)):
        raise Denied("Invalid pending CI request identities")
    return pending


def _write(project, role_name, pending) -> None:
    path = _path(project, role_name)
    if not pending:
        try:
            path.unlink()
        except FileNotFoundError:
            pass
        return
    write_json(path, {"version": CONCLUSIONS_VERSION, "pending": list(pending)})


def note_pending(project, role_name, identities) -> None:
    """Append unique identities under the request lock; refuse an unsafe update."""
    entries = read_pending(project, role_name)
    for identity in identities:
        if not is_digest(identity):
            raise Denied("Invalid pending CI request identity")
        if identity not in entries:
            entries.append(identity)
    try:
        _write(project, role_name, entries[-MAX_PENDING:])
    except OSError as exc:
        raise Denied("Cannot persist CI conclusion requester before dispatch") from exc


def register_pending(project, requester, markers, *, recover_from):
    """Register under the reservation lock; recovery retains existing owners."""
    identities = {marker["request_id"]: None for marker in markers}
    for name in recover_from:
        for identity in read_pending(project, name):
            if identity in identities:
                if identities[identity] is not None:
                    raise Denied("CI conclusion requester is ambiguous")
                identities[identity] = name
    new = [identity for identity, owner in identities.items() if owner is None]
    if new:
        note_pending(project, requester, new)


def consume_pending(project, role_name, identities) -> None:
    """Remove delivered identities from the opening recipient's record."""
    consume_for_roles(project, (role_name,), identities)


def consume_for_roles(project, roles, identities) -> None:
    """Serialize removal with registration and concurrent handoffs."""
    try:
        removed = {identity for identity in identities if isinstance(identity, str)}
        if not removed:
            return
        from mizu_development.ci_requests import CiRequests
        with lock(CiRequests(project.root).lock):
            for role_name in roles:
                try:
                    entries = read_pending(project, role_name)
                    kept = [entry for entry in entries if entry not in removed]
                    if kept != entries:
                        _write(project, role_name, kept)
                except (MizuError, OSError):
                    continue
    except Exception:
        return


def deliverable(project, project_config, role_name) -> list:
    """Validated conclusions of this role's pending requests (never raises).

    Each entry names the request identity, the publication the run ran on,
    its SHA and workflow, and the sealed ``conclusion``. ``branch`` is the
    receipt's branch and ``moved`` counts the branch's publications after
    the one it ran on (0 is the head); ``moved`` is None when that is
    unknown, such as a rewritten line or an unreadable order.
    """
    try:
        pending = read_pending(project, role_name)
        if not pending:
            return []
        from mizu_development.ci_requests import CiRequests
        from mizu_development.publication import Publication
        store = CiRequests(project.root, project_config.ci_requests)
        rows = []
        for identity in pending:
            try:
                record = store.outcome(identity)
            except (MizuError, OSError):
                continue
            terminal = record.get("terminal") if isinstance(record, dict) else None
            workflows = record.get("workflows") if isinstance(record, dict) else None
            if (not isinstance(terminal, dict) or terminal.get("conclusion") not in ("success", "failure")
                    or not isinstance(record.get("publication_id"), str)
                    or not isinstance(record.get("sha"), str)
                    or not isinstance(workflows, list) or len(workflows) != 1
                    or not isinstance(workflows[0], str)):
                continue
            rows.append({"request_id": identity, "publication_id": record["publication_id"],
                         "sha": record["sha"], "workflow": workflows[0],
                         "conclusion": terminal["conclusion"]})
        wanted: dict = {}
        for row in rows:
            try:
                receipt = Publication.read_receipt(project.root, row["publication_id"])
            except (MizuError, OSError):
                continue
            branch = receipt.get("branch")
            if isinstance(branch, str) and branch:
                row["branch"] = branch
                wanted.setdefault(branch, set()).add(row["publication_id"])
        if wanted:
            from mizu_development.ci_polling import publication_order
            ranks, complete, _ = publication_order(project, project_config, wanted, key="publication_id")
            for row in rows:
                branch = row.get("branch")
                row["moved"] = (ranks[branch].get(row["publication_id"])
                                if branch in complete and branch in ranks else None)
        return rows
    except Exception:
        return []


def valid_entry(entry) -> bool:
    """The exact bounded prompt schema of one delivered conclusion."""
    try:
        if not isinstance(entry, dict) or set(entry) - {"request_id", "publication_id", "sha",
                                                       "workflow", "conclusion", "branch", "moved"}:
            return False
        if not (is_digest(entry.get("request_id"))
                and is_digest(entry.get("publication_id"))):
            return False
        validate_ci_request(entry.get("sha"), [entry.get("workflow")])
        if entry.get("conclusion") not in ("success", "failure"):
            return False
        if "branch" in entry:
            check_branch(entry["branch"])
        if "moved" in entry and not (entry["moved"] is None
                                    or type(entry["moved"]) is int and entry["moved"] >= 0):
            return False
        return True
    except Denied:
        return False


def projected_ids(opening: dict) -> tuple[str, ...]:
    """Freeze only the IDs in the actual serialized host opening for handoff."""
    rows = opening.get("external_check_wake", {}).get("conclusions", [])
    return tuple(row["request_id"] for row in rows)
