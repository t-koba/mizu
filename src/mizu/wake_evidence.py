"""Bounded local observer-cursor reads and wake-generation comparison."""
from __future__ import annotations

from functools import cached_property

from .errors import Busy, Denied, LimitExceeded
from .fs import digest, is_digest, read_json


#: Bound for versioned role cursors: snapshot/code, wake generation, and (for
#: read-only completion) state digest, outcome and validated compact progress.
OBSERVED_CURSOR_MAX_BYTES = 4096
OBSERVED_CURSOR_SCHEMA = 1


def is_current_observed_cursor(value) -> bool:
    """Return whether local observation state declares the current schema."""
    return (isinstance(value, dict)
            and type(value.get("schema")) is int
            and value["schema"] == OBSERVED_CURSOR_SCHEMA)


def validated_observation(project, holder, cursor, source):
    """Validate a code binding, allowing same-code successors.

    The deployment parses claims into retention roots (snapshots and run).
    Only verification against those records can return a receipt. Absence
    returns None; malformed or unverified claims must raise, not downgrade
    to a plain observation.
    """
    if (not isinstance(holder, str) or not holder or not is_current_observed_cursor(cursor)
            or not is_digest(cursor.get("snapshot")) or not is_digest(cursor.get("code_digest"))
            or not isinstance(source, dict) or not is_digest(source.get("id"))
            or cursor["code_digest"] != source.get("code_digest")):
        raise Denied("Invalid observation or code digest")
    evidence = project.config.cursor_evidence(cursor, holder)
    return None if evidence is None else evidence.verify(project, cursor["code_digest"])


def observed(project, holder, cursor, source, *, require_receipt=False) -> bool:
    try:
        receipt = validated_observation(project, holder, cursor, source)
    except (OSError, ValueError, TypeError, AttributeError, RecursionError, Busy, Denied, LimitExceeded):
        return False
    return receipt is not None or not require_receipt


def _normalized_wake_generation(value) -> str:
    """Fail closed on malformed local control generations without crashing a run."""
    return value if isinstance(value, str) else ""


def _wake_generation_digest(value) -> str:
    """Bound observer cursor state to a valid generation or the empty sentinel."""
    return digest(_normalized_wake_generation(value).encode())


def read_cursor(project, role_name) -> dict:
    """Read the current generation for re-admission; only absence defaults."""
    return read_json(project.root / "observed" / f"{role_name}.json", {},
                     max_bytes=OBSERVED_CURSOR_MAX_BYTES)


def _role_cursor(project, role_name) -> dict:
    """Read bounded local observation evidence; unsafe/malformed cursors close."""
    try:
        cursor = read_cursor(project, role_name)
        return cursor if is_current_observed_cursor(cursor) else {}
    except (OSError, ValueError, Busy, Denied, LimitExceeded):
        return {}


def _operator_woke(control, cursor, *, observer=False) -> bool:
    raw_generation = control.get("wake_generation", "")
    if not isinstance(raw_generation, str):
        return False
    generation = raw_generation
    if observer:
        # A digest keeps the observer cursor bounded without narrowing the
        # publisher's existing control-generation contract. Malformed local
        # control state is the empty sentinel, never a wake or a crash.
        return (_wake_generation_digest(generation) !=
                cursor.get("wake_generation_digest", _wake_generation_digest("")))
    seen = _normalized_wake_generation(cursor.get("wake_generation", ""))
    return generation != seen


class WakeSample:
    """One admission sample over local cursor and snapshot evidence.

    Mechanism only: deployment policy (wait deadlines, self-admission,
    completion preparation, opening binding) subclasses this sample.
    """

    def __init__(self, project, role, snapshot=None):
        self.project = project
        self.role = role
        self.observer = role.workspace != "write"
        if snapshot is not None:
            self.snapshot = snapshot

    @cached_property
    def snapshot(self):
        return self.project.snapshots.get()

    @cached_property
    def cursor(self):
        return _role_cursor(self.project, self.role.name)

    def receipt_required(self) -> bool:
        """Policy hook: whether this deployment requires receipt proof.

        The mechanism default is False; the deployment sample subclass
        supplies its own capability-based rule.
        """
        return False

    @cached_property
    def code_observed(self):
        return observed(self.project, self.role.name, self.cursor, self.snapshot,
                        require_receipt=self.receipt_required())

    @property
    def record(self):
        return self.cursor if self.observer else self.snapshot

    def operator_woke(self, control):
        return _operator_woke(control, self.record, observer=self.observer)

    def goal_changed(self):
        return not self.observer and digest(self.project.goal.encode()) != self.snapshot["goal_digest"]
