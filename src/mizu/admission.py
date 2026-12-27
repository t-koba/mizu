"""Local cross-process FIFO admission, separate from active execution locks.

The queue orders the admissions; a role's exclusion is a different thing, and
its path is defined here because the admission is what takes it. An invocation
holds its role exclusion while admitted, not across a released selector wait.
"""
from __future__ import annotations

import contextlib
import json
import os
import stat
import threading
import time
import uuid
from collections.abc import Sequence
from pathlib import Path
from datetime import datetime

from .errors import Busy, Denied
from .fs import DIGEST, ID, canonical, lock, now, write_json


#: Admission owns the queue's directory and state filename; every reader and
#: watcher derives its path from these names.
QUEUE_ROOT_NAME = "slots"
QUEUE_STATE_NAME = "queue.json"


def queue_root(config) -> Path:
    """Return the directory holding this configuration's admission queue.

    Bounds: one configuration's data directory. Trust: local state. Failure:
    never raises.
    """
    return config.data / QUEUE_ROOT_NAME


def queue_state_path(root_or_config) -> Path:
    """Return the queue state file for a queue root or a configuration.

    Both a caller holding only a bounded queue root and a caller holding the
    configuration name the same owner-defined file. Bounds: one root or
    configuration. Trust: local state. Failure: never raises.
    """
    root = root_or_config if isinstance(root_or_config, Path) else queue_root(root_or_config)
    return root / QUEUE_STATE_NAME


def role_exclusion(project: Path, role: str) -> Path:
    """Return the lock held throughout an admission of ``role``.

    Every caller that must exclude a live role takes this path, so the
    exclusion the invocation holds and the exclusion another caller avoids
    cannot drift apart.

    Bounds: one project root, one role name. Trust: local state. Failure:
    never raises.
    """
    return project / "locks" / f"run-{role}.lock"


def session_exclusion(project: Path, role: str) -> Path:
    """Reset takes this exclusively alongside role exclusion. Session users
    outside dispatch admission share it without blocking other dispatches.
    """
    return project / "locks" / f"session-{role}.lock"


def check_slot_exclusion(project: Path, slot: int) -> Path:
    """Return the lock the check runner holds while it occupies ``slot``.

    A check job's container belongs to the runner, not to a role, so the
    runner holds the exclusion of the compute slot it occupies. A sweep
    finds that exclusion held and refuses, and a runner cannot start a job
    inside a sweep's own window. The set is bounded by the number of
    compute slots, so it never grows with the number of jobs a project has
    run.

    Bounds: one project root, one slot index. Trust: local state. Failure:
    never raises.
    """
    return role_exclusion(project, f'check-slot-{slot}')


def check_slot_exclusions(project: Path, slots: int) -> list[Path]:
    """Return every compute slot exclusion a project-wide sweep must hold.

    The named slots are always included, whether or not a runner has
    occupied them yet, so a runner that starts inside a sweep's window
    cannot start at all.

    Bounds: one project root, one bounded slot count. Trust: local state.
    Failure: never raises.
    """
    return [check_slot_exclusion(project, slot) for slot in range(max(0, slots))]


def role_exclusions(project: Path, roles: Sequence[str] = ()) -> list[Path]:
    """Return every role exclusion the project must exclude.

    The named roles are always included, whether or not they have ever run,
    and so is every exclusion that already exists in the project: the
    existence of a lock file is not a liveness fact, because the file
    appears when a role takes its exclusion, and a delegated child's role
    need not be enabled for the project. The set must name both, or a role
    that has not run yet would be unprotected.

    Bounds: one project root, one bounded directory listing, one path per
    role. Trust: local state. Failure: an unreadable locks directory is
    refused, because an empty set would exclude nothing.
    """
    directory = project / "locks"
    found = {role_exclusion(project, role) for role in roles}
    try:
        with os.scandir(directory) as entries:
            for entry in entries:
                name = entry.name
                if name.startswith("run-") and name.endswith(".lock") and ID.fullmatch(name[4:-5]):
                    found.add(directory / name)
    except FileNotFoundError:
        pass
    except OSError as exc:
        raise Denied("Role exclusions are unreadable") from exc
    return sorted(found)


class _Invalid(Busy):
    """Invalid coordination state cannot be resolved by waiting for capacity."""


class _Full(Busy):
    """Queue overflow is a deferral, not another wait for a pending place."""


def _valid_resource(resource):
    """Whether a resource path names a project-relative lock the queue holds."""
    if not isinstance(resource, str):
        return False
    parts = resource.split("/")
    if len(parts) != 3 or not ID.fullmatch(parts[0]) or parts[1] != "locks":
        return False
    name = parts[2]
    return name == "workspace.lock" or (name.startswith("run-") and name.endswith(".lock")
                                        and ID.fullmatch(name[4:-5]) is not None)


def _valid_enqueued_at(value):
    """Whether a value is a bounded, aware enqueue instant."""
    if not isinstance(value, str) or len(value) > 32:
        return False
    try:
        return datetime.fromisoformat(value).tzinfo is not None
    except ValueError:
        return False


def _read_state(root: Path, capacity: int, state_bytes: int) -> list:
    """Read the queue file's tickets, or fail closed.

    Schema: ``{"version": 1, "tickets": [...]}``; a ticket names its
    identity, its pending-slot owner, the resources it waits for, and
    the aware instant it was enqueued at. Bounds: the file is at
    most ``state_bytes``, the ticket list is at most ``capacity`` long, and
    every field is bounded. Here ``capacity`` is the accepted owner/count
    bound, which may exceed the new-enqueue limit while old tickets drain.
    Trust: local coordination state. Failure:
    ``_Invalid`` for an unreadable, oversized or malformed file, so a
    caller never orders admissions from state nobody can read.
    """
    try:
        path = queue_state_path(root)
        nofollow = getattr(os, "O_NOFOLLOW", 0)
        flags = os.O_RDONLY | nofollow | getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_BINARY", 0)
        try:
            # Without O_NOFOLLOW (notably Windows), reject known links and
            # special files first. This fallback cannot prevent replacement
            # between lstat and open; the local data directory must be trusted.
            if not nofollow and not stat.S_ISREG(path.lstat().st_mode):
                raise ValueError("Non-regular queue state")
            fd = os.open(path, flags)
        except FileNotFoundError:
            return []
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode):
                raise ValueError("Non-regular queue state")
            if info.st_size > state_bytes:
                raise ValueError("Oversized queue state")
            # The configured bound can be enormous even for a tiny file.
            # Allocate only for bytes received, with fixed-size requests.
            raw = bytearray()
            while chunk := os.read(fd, min(64 * 1024, state_bytes + 1 - len(raw))):
                raw.extend(chunk)
                if len(raw) > state_bytes:  # Also catch growth after fstat.
                    raise ValueError("Oversized queue state")
        finally:
            os.close(fd)
        state = json.loads(raw)
    except (OSError, ValueError, RecursionError):
        raise _Invalid("Execution admission queue is unreadable") from None
    if (not isinstance(state, dict) or set(state) != {"version", "tickets"}
            or type(state["version"]) is not int or state["version"] != 1
            or not isinstance(state["tickets"], list) or len(state["tickets"]) > capacity):
        raise _Invalid("Execution admission queue is invalid")
    tickets = state["tickets"]
    owners, identities = set(), set()
    for ticket in tickets:
        if (not isinstance(ticket, dict)
                or not {"id", "owner", "resources", "enqueued_at"} <= set(ticket)
                or not set(ticket) <= {"id", "owner", "resources", "enqueued_at", "external", "evidence"}
                or ("external" in ticket and type(ticket["external"]) is not bool)
                or ("evidence" in ticket and not (
                    isinstance(ticket["evidence"], dict) and set(ticket["evidence"]) == {"binding"}
                    and isinstance(ticket["evidence"]["binding"], str)
                    and DIGEST.fullmatch(ticket["evidence"]["binding"])))
                or not isinstance(ticket["id"], str) or len(ticket["id"]) != 32
                or any(c not in "0123456789abcdef" for c in ticket["id"])
                or type(ticket["owner"]) is not int or not 0 <= ticket["owner"] < capacity
                or not isinstance(ticket["resources"], list) or len(ticket["resources"]) > 2
                or any(not _valid_resource(p) for p in ticket["resources"])
                or ticket["owner"] in owners or ticket["id"] in identities
                or not _valid_enqueued_at(ticket["enqueued_at"])):
            raise _Invalid("Execution admission queue is invalid")
        owners.add(ticket["owner"])
        identities.add(ticket["id"])
    return tickets


class _PendingAdmission:
    """One live fail-fast ticket reusable by a later admission in this process."""

    def __init__(self, identity: str, manager):
        self.identity = identity
        self.manager = manager
        # At most one call may reuse/release this manager at a time. The claim
        # is dropped when a fail-fast attempt returns while retaining its ticket.
        self.claim = threading.Lock()
        self.claim.acquire()


_PENDING_ADMISSIONS: dict[tuple[str, ...], _PendingAdmission] = {}
_PENDING_ADMISSIONS_LOCK = threading.Lock()


class _Queue:
    """A bounded list under queue.lock; fixed pending locks prove liveness.

    State is local coordination data: version 1, tickets in arrival order, each
    with a hex id, pending-lock index, zero to two project-relative lock paths,
    and the bounded, aware ISO-8601 instant it was enqueued at. enqueued_at is
    required display metadata; it never affects ordering, cancellation or
    kernel-lock liveness. Tickets without a valid enqueued_at are malformed:
    admission read and dequeue fail closed without reaping or reordering them.
    Optional evidence metadata is one source-binding hash, not configuration
    or session/provider state; a ticket without evidence stays lawful and
    distinct from a malformed ticket. No Context, PID, clock lease or cache
    prediction is stored.
    Kernel locks make dead owners reclaimable without PID-reuse/TTL guesses.
    All dispatch locks are nonblocking, including the short queue transaction.
    """

    def __init__(self, config, resources, *, reuse_pending=False, observe=False,
                 evidence_source=None, evidence_source_factory=None, capture_choices=True):
        self.root = queue_root(config)
        self.capacity = config.limits.admission_queue_capacity
        self.slots = config.limits.parallel_runs
        self.projects = config.data / "projects"
        # A project root need not sit under data/projects: the live smoke
        # probe's isolated root does not. Its lock paths still key the queue
        # by the project's directory name, so version-1 tickets keep their
        # shape and this queue can map its own resources back to real paths.
        keys, paths, project = [], {}, None
        try:
            for value in resources:
                path = Path(value)
                root = path.parent.parent
                if (not path.is_absolute() or path.parent.name != "locks"
                        or root.parent == root):
                    raise ValueError
                if project is None:
                    project = root
                elif root != project:
                    raise ValueError
                key = f"{root.name}/locks/{path.name}"
                if paths.get(key, path) != path:
                    raise ValueError
                paths[key] = path
                keys.append(key)
        except (TypeError, ValueError):
            raise Denied("Execution admission resources are invalid") from None
        self.paths = paths
        self.resources = tuple(keys)
        # A project outside data/projects cannot be probed by a peer that only
        # has the persisted key. Mark its tickets so peers treat them as
        # blocked instead of resolving a same-named managed path.
        self.external = bool(paths) and project != self.projects / project.name
        if len(self.resources) > 2 or any(not _valid_resource(p) for p in self.resources):
            raise Denied("Execution admission resources are invalid")
        # Version-1 queues previously used parallel_runs for pending owners
        # and count. Read those still-configured places so live tickets drain;
        # only new enqueues use the independently configured capacity.
        self.read_capacity = max(self.capacity, self.slots)
        self.state_bytes = _state_bytes(self.read_capacity)
        self.identity = uuid.uuid4().hex
        self.alive = None
        self.reuse_pending = bool(reuse_pending)
        self.pending_claim = None
        self.observe = observe
        self.observation = None
        self.evidence_source = evidence_source
        self.evidence_source_factory = evidence_source_factory
        self.capture_choices = bool(capture_choices)

    def _evidence_source(self):
        if self.evidence_source is None and self.evidence_source_factory is not None:
            factory, self.evidence_source_factory = self.evidence_source_factory, None
            try:
                self.evidence_source = factory()
            except Exception:
                # Evidence is optional; failure never changes admission.
                self.evidence_source = None
        return self.evidence_source

    def _pending_key(self):
        # Different Mizu state roots are independent admission domains even
        # when their project-relative resource names happen to be identical.
        root = os.path.normcase(os.path.realpath(self.root))
        return (root, *self.resources)

    def _pending(self, owner):
        return lock(self.root / f"pending-{owner}.lock", blocking=False)

    def _read(self):
        tickets = _read_state(self.root, self.read_capacity, self.state_bytes)
        live = []
        for ticket in tickets:
            if ticket["id"] == self.identity and self.alive is not None:
                live.append(ticket)
                continue
            try:
                with self._pending(ticket["owner"]):
                    pass
            except Busy:
                live.append(ticket)
        if live != tickets:
            self._write(live)
        return live

    def _write(self, tickets):
        write_json(queue_state_path(self.root), {"version": 1, "tickets": tickets})

    def _enqueue(self, tickets):
        if len(tickets) >= self.capacity:
            raise _Full("Execution admission queue is full")
        key = self._pending_key()
        if self.reuse_pending:
            with _PENDING_ADMISSIONS_LOCK:
                entry = _PENDING_ADMISSIONS.get(key)
                if entry is not None:
                    if not entry.claim.acquire(blocking=False):
                        raise _Full("An admission for these resources is already active")
                    if any(ticket["id"] == entry.identity for ticket in tickets):
                        self.identity = entry.identity
                        self.alive = entry.manager
                        self.pending_claim = entry.claim
                        return
                    # The row was reaped while its process-local pointer
                    # survived. Retire the stale manager before replacing it.
                    with contextlib.suppress(Exception):
                        entry.manager.__exit__(None, None, None)
                    if _PENDING_ADMISSIONS.get(key) is entry:
                        del _PENDING_ADMISSIONS[key]
                    entry.claim.release()
        occupied = {ticket["owner"] for ticket in tickets}
        for owner in range(self.capacity):
            if owner in occupied:
                continue
            manager = self._pending(owner)
            try:
                manager.__enter__()
            except Busy:
                continue
            self.alive = manager
            ticket = {"id": self.identity, "owner": owner,
                      "resources": list(self.resources), "enqueued_at": now()}
            if self.external:
                ticket["external"] = True
            source = self._evidence_source()
            if source is not None:
                with contextlib.suppress(Exception):
                    ticket["evidence"] = source.metadata
            tickets.append(ticket)
            self._write(tickets)
            if self.reuse_pending:
                entry = _PendingAdmission(self.identity, manager)
                with _PENDING_ADMISSIONS_LOCK:
                    _PENDING_ADMISSIONS[key] = entry
                    self.pending_claim = entry.claim
            return
        raise _Full("Execution admission queue is full")

    def _resources(self, stack, resources):
        for resource in resources:
            path = self.paths.get(resource)
            if path is None:
                path = self.projects / resource
                # A peer's ticket may name a project outside data/projects
                # (the live smoke probe's isolated root). There is no local
                # mapping for it, so treat it as blocked instead of creating
                # a stray lock under the managed root.
                if not path.parent.is_dir():
                    raise Busy("Older execution admission resource is unavailable")
            stack.enter_context(lock(path, blocking=False))

    def _slots(self, stack):
        for index in range(self.slots):
            path = self.root / f"{index}.lock"
            manager = lock(path, blocking=False)
            try:
                stack.enter_context(manager)
                return
            except Busy:
                continue
        raise Busy("All configured execution slots are in use")

    def _candidate(self, ticket, *, bypassed):
        """Reuse transaction facts; never lock or resolve an alternative."""
        row = {"admission_id": ticket["id"], "readiness": "unknown",
               "unknown_reason": "readiness_not_established", "profile": None, "engine": None,
               "session": {"key": None, "generation": None,
                           "unknown_reason": "readiness_not_established"}}
        if ticket.get("external"):
            row["unknown_reason"] = "external_project"
            return row
        if ticket["id"] != self.identity:
            if ticket["id"] in bypassed:
                row.update(readiness="busy", unknown_reason=None)
                row["session"]["unknown_reason"] = "resources_busy"
            return row
        # Called only after this request's real resource and slot acquisitions.
        # Keep identity failures explicit even when its locks are held.
        try:
            source = self._evidence_source()
            if source is None:
                return row
            if "evidence" not in ticket:
                return row
            row.update(source(ticket, held=False))
            if row["unknown_reason"] is not None:
                return row
            row.update(source(ticket, held=True))
            if row["unknown_reason"] is None:
                row.update(readiness="ready", unknown_reason=None)
        except Exception:
            row.update(readiness="unknown", unknown_reason="unsafe_or_unavailable_identity")
            row["session"] = {"key": None, "generation": None,
                              "unknown_reason": "unsafe_or_unavailable_identity"}
        return row

    def _choices(self, tickets, bypassed):
        candidates = [dict(ticket) for ticket in tickets]
        if not any(t["id"] == self.identity for t in candidates):
            current = {"id": self.identity, "resources": list(self.resources), "external": self.external}
            source = self._evidence_source()
            if source is not None:
                current["evidence"] = source.metadata
            candidates.append(current)
        bypassed = set(bypassed)
        rows = [self._candidate(ticket, bypassed=bypassed) for ticket in candidates]
        return {"candidates": rows, "total": len(candidates), "omitted": 0,
                "complete": all(row["readiness"] != "unknown" for row in rows)}

    def attempt(self, *, enqueue):
        """Return a held ExitStack, or Busy with no dispatch locks held.

        All callers may skip older resource-blocked tickets, retaining their
        original place. They never skip a ready ticket. Ordinary fail-fast
        callers do not enqueue; explicit enqueue requests may retain a ticket.
        A pending place is needed only if dispatch cannot proceed.
        """
        with lock(self.root / "queue.lock", blocking=False):
            tickets = self._read()
            if (self.pending_claim is not None
                    and not any(ticket["id"] == self.identity for ticket in tickets)):
                # A process-local pointer outlived its serialized ticket.
                # Release it inside the queue transaction before retrying with
                # a fresh identity; never rewrite queue state outside its lock.
                self._release_pending()
                self.identity = uuid.uuid4().hex
                tickets = self._read()
            attempt = contextlib.ExitStack()
            bypassed = []
            try:
                for ticket in tickets:
                    if ticket["id"] == self.identity:
                        break
                    if ticket.get("external"):
                        # The persisted key names a project outside
                        # data/projects, so there is no local path to probe.
                        # Treat the peer as blocked; its owner still runs it.
                        continue
                    try:
                        with contextlib.ExitStack() as probe:
                            self._resources(probe, ticket["resources"])
                    except Busy:
                        bypassed.append(ticket["id"])
                        continue
                    raise Busy("Older execution admission is ready")
                self._resources(attempt, self.resources)
                self._slots(attempt)
                if self.alive is not None:
                    self._write([t for t in tickets if t["id"] != self.identity])
                    # Free the pending place in the same transaction as its
                    # row: no peer may observe a free row with a held lock.
                    self._release_pending()
                # Observe only facts established by the real transaction,
                # with the selected request's actual dispatch locks still held.
                choices = None
                if self.observe and self.capture_choices and tickets:
                    with contextlib.suppress(Exception):
                        choices = self._choices(tickets, bypassed)
                if self.observe and tickets:
                    with contextlib.suppress(Exception):
                        order = [t["id"] for t in tickets]
                        position = order.index(self.identity) + 1 if self.identity in order else None
                        self.observation = {
                            "admission_id": self.identity, "queued": position is not None,
                            "fifo_position": position, "live_ticket_ids": order,
                            # External peers are skipped without a probe and
                            # must not be reported as source-observed busy.
                            "bypassed_busy_ticket_ids": bypassed,
                            "later_tickets_unexamined": len(order) - position if position else 0,
                            "affinity": None, "affinity_reason": "not_available_before_dispatch",
                            "choice_set": choices or {"candidates": [], "total": len(order) + (position is None),
                                                      "omitted": len(order) + (position is None),
                                                      "complete": False}}
                return attempt
            except Busy:
                attempt.close()
                if enqueue and self.alive is None:
                    self._enqueue(tickets)
                raise
            except BaseException:
                attempt.close()
                raise

    def _release_pending(self):
        with _PENDING_ADMISSIONS_LOCK:
            if self.alive is not None:
                manager = self.alive
                manager.__exit__(None, None, None)
                if self.reuse_pending:
                    key = self._pending_key()
                    entry = _PENDING_ADMISSIONS.get(key)
                    if (entry is not None and entry.identity == self.identity
                            and entry.manager is manager):
                        del _PENDING_ADMISSIONS[key]
                self.alive = None
            if self.pending_claim is not None:
                if self.pending_claim.locked():
                    self.pending_claim.release()
                self.pending_claim = None

    def close(self):
        # Release first: even if another transaction is in progress, this
        # ticket is now inactive and the next reader reaps it before ordering
        # or capacity checks. Never wait for a peer to finish cleanup.
        if self.alive is not None:
            self._release_pending()
            try:
                with lock(self.root / "queue.lock", blocking=False):
                    self._read()
            except Busy:
                pass


def has_live_demand(config) -> bool:
    """Whether a verified live FIFO ticket exists at this instant.

    This is a fail-closed scheduling observation, not an admission or a
    reservation: it never edits ticket order or acquires execution resources.
    The queue lock pins the bounded ticket list while pending-lock probes
    distinguish live owners from stale rows. If queue state, attribution, or
    the observation lock is ambiguous, report no demand.
    """
    root = queue_root(config)
    capacity = max(config.limits.admission_queue_capacity, config.limits.parallel_runs)
    try:
        with lock(root / "queue.lock", blocking=False):
            tickets = _read_state(root, capacity, _state_bytes(capacity))
            for ticket in tickets:
                try:
                    with lock(root / f"pending-{ticket['owner']}.lock", blocking=False):
                        continue
                except Busy:
                    # A live ticket must name one unambiguous project/role
                    # resource set before it can trigger a scheduler handoff.
                    if (len(set(ticket["resources"])) != len(ticket["resources"])
                            or _wait_view(ticket) is None):
                        return False
                    return True
    except (Busy, OSError, ValueError, TypeError):
        return False
    return False


def waiting(config, project: str) -> list:
    """Every live admission ticket of one project, for the operator's view.

    A ticket is live when its pending-slot lock is still held, so a ticket
    whose owner died is not reported as a waiter. Schema: one entry per
    ticket, naming the roles it waits for, its pending-slot index (not an
    execution slot) and the instant it was enqueued. Bounds: at
    most ``max(admission_queue_capacity, parallel_runs)`` entries, allowing
    version-1 tickets from the prior parallel_runs-based capacity to drain.
    Trust: local coordination state. Failure: an unreadable or malformed
    queue reports nothing rather than a waiter nobody can verify. Tickets
    without a valid enqueued_at are malformed and fail admission read and
    dequeue; valid tickets stay inspectable here and cancellable by
    releasing their pending lock.
    """
    root = queue_root(config)
    capacity = max(config.limits.admission_queue_capacity, config.limits.parallel_runs)
    try:
        tickets = _read_state(root, capacity, _state_bytes(capacity))
    except _Invalid:
        return []
    live = []
    for ticket in tickets:
        try:
            with lock(root / f"pending-{ticket['owner']}.lock", blocking=False):
                continue
        except Busy:
            pass
        view = _wait_view(ticket)
        if view is not None and view["project"] == project:
            live.append(view)
    return live


def _wait_view(ticket: dict) -> dict | None:
    """One waiter or None; ``slot`` is its pending index, not an execution slot."""
    projects = {path.split("/")[0] for path in ticket["resources"]}
    roles = sorted(path.split("/")[2][4:-5] for path in ticket["resources"]
                   if path.split("/")[2].startswith("run-"))
    if len(projects) != 1 or not roles:
        # A ticket the operator cannot attribute names no waiter.
        return None
    view = {"project": projects.pop(), "roles": roles, "slot": ticket["owner"],
            "enqueued_at": ticket["enqueued_at"]}
    return view


def _state_bytes(capacity: int) -> int:
    """The queue file byte bound for the accepted pending-owner/count bound."""
    longest = f"{'a' * 63}/locks/run-{'a' * 63}.lock"
    return len(canonical({"version": 1, "tickets": []})) + capacity * len(canonical(
        {"id": "f" * 32, "owner": capacity - 1, "resources": [longest, longest],
         "enqueued_at": "2099-01-01T00:00:00.000000+00:00", "external": False,
         "evidence": {"binding": "f" * 64}}))


@contextlib.contextmanager
def admission(config, resources=(), *, wait=False, enqueue=False, stop=None, check=None,
              observation_sink=None, identity_sink=None, evidence_source=None,
              evidence_source_factory=None, capture_choices=True):
    """Admit one work unit; lend nothing and never preempt an active driver.

    New-enqueue capacity is admission_queue_capacity, independent of
    parallel_runs. Reads accept up to max(admission_queue_capacity, parallel_runs)
    pending owners/tickets so prior version-1 queues can drain. Overflow and
    unreadable or invalid queue state are immediate Busy; caller-supplied
    resources that do not name a project lock path are Denied. Optional
    evidence_source supplies a binding hash and read-only candidate facts;
    only an observation sink enables capture of transaction facts. Evidence
    failures never refuse admission. The operator selects the
    admission_wait_seconds bound on the wait for capacity (0 means until dispatch or cancellation);
    the bound starts when the wait starts, so a caller that is admitted
    without waiting is never refused as an expired wait, and an admitted
    run is never refused by it. Poll at idle_seconds with no role/workspace/
    execution-slot locks; stop wakes the wait. check revalidates normal
    authority/budget before each attempt and at dispatch,
    outside the queue transaction. Only Busy contention retries. Success
    removes the ticket and releases its pending lock in one transaction;
    cancellation and other errors invalidate it in finally.
    Dead/stale entries are reaped by the next transaction. Active slot lock
    files remain the independent hard cap. Queue/slot files live under data/slots;
    lock inodes are never unlinked. Invalid state fails closed with Busy.
    Optional observation_sink receives one local dict only after successful
    revalidation with live tickets. Its two id lists are bounded by
    max(admission_queue_capacity, parallel_runs), including prior version-1
    tickets. The optional choice_set also includes an unqueued current
    request (at most one extra candidate). Only the selected request's held
    resources/slot and resource-busy tickets bypassed by the real FIFO scan
    establish readiness; all other candidates remain unknown. No additional
    resource/slot locks are acquired, and only the selected session is read.
    It contains no paths/payloads. capture_choices=False skips choice details;
    it preserves the observation/omitted count and never changes admission.
    Later tickets remain unexamined, never ranked.
    Optional identity_sink receives the source-owned queue identity after every
    successful revalidation, including uncontended admissions. It is local
    evidence only, not admission authority. Capture/sink exceptions are ignored;
    the yielded elapsed float is unchanged.
    """
    stop = stop if stop is not None else threading.Event()
    admission_started = time.monotonic()
    window = config.limits.admission_wait_seconds
    # The bound is a wait for capacity, so it is armed when the wait begins
    # and not before. A caller that is admitted without waiting has no wait
    # to expire, and a revalidation that is slow on a loaded host must not
    # refuse a run that never queued.
    deadline = None
    queue = _Queue(config, resources, reuse_pending=bool(not wait and enqueue),
                   observe=observation_sink is not None, evidence_source=evidence_source,
                   evidence_source_factory=evidence_source_factory,
                   capture_choices=capture_choices)
    if not wait and enqueue:
        _reuse_pending_admission(queue)
    retain_pending = False
    try:
        while True:
            if stop.is_set():
                raise Busy("Run stopped before execution admission")
            if check is not None:
                check()
            if deadline is not None and time.monotonic() >= deadline:
                raise Busy("Execution admission wait expired")
            try:
                attempt = queue.attempt(enqueue=bool(wait or enqueue))
            except (_Full, _Invalid) as exc:
                raise Busy(str(exc)) from None
            except Busy:
                if not wait:
                    retain_pending = True
                    raise
                if deadline is None and window:
                    deadline = time.monotonic() + window
                remaining = (max(0.0, deadline - time.monotonic())
                             if deadline is not None else config.limits.idle_seconds)
                stop.wait(min(config.limits.idle_seconds, remaining))
                continue
            # The successful transaction already retired the pending ticket,
            # so the wait for capacity is over. The dispatch revalidation
            # still applies, but an expired wait cannot refuse a run that
            # has already been admitted.
            with attempt:
                if stop.is_set():
                    raise Busy("Run stopped before execution admission")
                if check is not None:
                    check()
                elapsed = max(0.0, time.monotonic() - admission_started)
                if observation_sink is not None and queue.observation is not None:
                    with contextlib.suppress(Exception):
                        observation_sink({**queue.observation, "elapsed_seconds": elapsed})
                if identity_sink is not None:
                    with contextlib.suppress(Exception):
                        identity_sink(queue.identity)
                yield elapsed
            return
    finally:
        with _PENDING_ADMISSIONS_LOCK:
            key = queue._pending_key()
            entry = _PENDING_ADMISSIONS.get(key)
            keep_queued = (queue.reuse_pending and not wait and bool(enqueue)
                           and retain_pending
                           and not stop.is_set() and entry is not None
                           and entry.identity == queue.identity
                           and entry.manager is queue.alive and queue.alive is not None)
            if keep_queued and queue.pending_claim is not None:
                # A fail-fast daemon ticket keeps its pending place and lock
                # alive for the next attempt, but no active call owns it now.
                if queue.pending_claim.locked():
                    queue.pending_claim.release()
                queue.pending_claim = None
        if not keep_queued:
            queue.close()


def _reuse_pending_admission(queue: "_Queue") -> None:
    """Claim and reuse a live fail-fast ticket scoped to this queue root."""
    key = queue._pending_key()
    with _PENDING_ADMISSIONS_LOCK:
        entry = _PENDING_ADMISSIONS.get(key)
        if entry is None or not entry.claim.acquire(blocking=False):
            return
        queue.identity = entry.identity
        queue.alive = entry.manager
        queue.pending_claim = entry.claim
        # Ticket validation and stale-row cleanup happen in attempt() while
        # holding queue.lock; this function only claims the process-local entry.
