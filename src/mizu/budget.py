"""Per-project request admission with an optional shared day total."""
from __future__ import annotations

import datetime as dt
import shutil
import stat
import unicodedata
from pathlib import Path

from .charge_ledger import (
    MAX_REQUEST_ID_CHARS, Charge, DayLedger, charge_line,
)
from .config import Limits, resolve_timezone
from .errors import Denied, InfraExceeded, LimitExceeded
from .fs import identifier, lock, safe_read


class _DayBoundExceeded(Exception):
    """A new charge would exceed the operator's day-state byte budget."""


class Budget:
    def __init__(self, root: Path, daily: int, retention_days: int = 31,
                 shared_daily: int = 0, timezone: str = "UTC",
                 day_file_bytes: int = Limits.budget_day_file_bytes):
        self.root, self.daily = root, daily
        self.retention_days = retention_days
        self.shared_daily = shared_daily
        self.day_file_bytes = day_file_bytes
        self.timezone = timezone
        self._tz = resolve_timezone(timezone)

    def _today(self) -> str:
        """Current budget day in the configured zone (UTC default unchanged)."""
        return dt.datetime.now(self._tz).date().isoformat()

    def _resolve_day(self, day: str | None) -> str:
        """Resolve an optional declared day, validating it as ISO ``YYYY-MM-DD``."""
        day = day or self._today()
        dt.date.fromisoformat(day)  # raises ValueError for a malformed day
        return day

    def _malformed_message(self) -> InfraExceeded:
        return InfraExceeded(
            f"{self.timezone} budget ledger is malformed; inspect data/budget")

    _DAY_SUFFIXES = (".charges", ".charges.lock", ".counts.json",
                     ".offset.json", ".meta.json", ".ids")

    def gc(self, *, keep_days: int | None = None, active_day: str | None = None) -> int:
        """Remove expired days' ledger files. Best-effort.

        Schema/bounds: a day is ``YYYY-MM-DD`` in the configured zone and all
        its state files (``.charges``, ``.counts.json``,
        ``.offset.json``, ``.meta.json``, ``.ids/``, ``.charges.lock``) share
        that prefix. Never reap the day locked for admission (``active_day``).
        ``keep_days`` defaults to the operator-selected
        ``retention_days`` (``[limits] retention_days``, default 31, 0 disables
        reaping). Trust: local operator state only. Retry: best-effort, skips
        unreadable entries. Evidence: returns the number of days reaped (one
        per expired day with state present). Failure: never raises for I/O;
        corrupt day names and unknown same-prefix files are skipped.
        """
        if keep_days is None:
            keep_days = self.retention_days
        if keep_days <= 0:
            return 0
        removed = 0
        try:
            today = dt.datetime.now(self._tz).date()
            expired: set[str] = set()
            for path in self.root.glob("????-??-??.*"):
                day = path.name[:10]
                try:
                    stale = (today - dt.date.fromisoformat(day)).days > keep_days
                except ValueError:
                    continue
                if stale and day != active_day:
                    expired.add(day)
            for day in expired:
                reaped = False
                for suffix in self._DAY_SUFFIXES:
                    target = self.root / f"{day}{suffix}"
                    try:
                        if target.is_dir() and not target.is_symlink():
                            shutil.rmtree(target)
                            reaped = True
                        elif target.is_file():
                            target.unlink()
                            reaped = True
                    except OSError:
                        continue
                if reaped:
                    removed += 1
        except OSError:
            pass
        return removed

    @staticmethod
    def _check_project(project: str) -> str:
        if not project:
            return ""
        try:
            return identifier(project)
        except Denied as exc:
            raise Denied(f"Invalid budget project: {exc}") from exc

    @staticmethod
    def _state_bytes(ledger: DayLedger) -> int:
        """Size of one day's ledger state; each component is stat'ed once."""
        total = 0
        for path in (ledger.log_path, ledger.counts_path, ledger.offset_path,
                     ledger.meta_path):
            try:
                total += path.stat().st_size
            except OSError:
                pass
        return total

    def _over_bound(self, ledger: DayLedger, project: str, request_id: str) -> bool:
        counts = ledger.counts()
        scope = counts["shared"] if not project else counts["projects"].get(project, 0)
        if scope >= self.daily or (self.shared_daily > 0
                                   and counts["shared"] >= self.shared_daily):
            return False  # admission's own exhaustion refusal takes precedence
        line = charge_line(Charge(id=request_id, project=project, seq=counts["shared"]))
        # One bounded line plus the sidecar publications that follow it.
        return self._state_bytes(ledger) + len(line) + 256 > self.day_file_bytes

    @staticmethod
    def _exhaustion_message(exc: InfraExceeded, project: str, timezone: str) -> str:
        """Restore Budget's user-facing exhaustion text, including the zone prefix."""
        text = str(exc)
        if text == "daily model-request shared budget exhausted":
            return f"{timezone} daily model-request shared budget exhausted"
        if text == "daily model-request budget exhausted":
            return f"{timezone} daily model-request budget exhausted"
        if text.startswith("daily model-request budget exhausted for project "):
            return f"{timezone} daily model-request budget exhausted for project '{project}'"
        return text

    def take(self, request_id: str, *, day: str | None = None, project: str = "") -> int:
        """Admit one request against the per-project limit and the shared total.

        Schema: ``request_id`` is an opaque caller string
        (``run:execution_attempt:sequence``); ``project`` is the validated
        project name (``""`` counts toward the shared aggregate).
        Bounds: per-project count below ``daily``; shared
        aggregate below ``shared_daily`` when positive; one day's ledger state
        at most ``day_file_bytes`` (``limits.budget_day_file_bytes``, default
        4 MiB). Trust: local operator state under the shared ``budget.lock``
        and the ledger lock, with the append-only log as system of record.
        Retry: idempotent per (project, request_id); a repeat returns the
        per-project count without charging. Retention reaping is best-effort
        and runs only when a new day's state is first written, never on a
        repeated same-day admission. Evidence: returns the per-project
        count (shared count when no project is named) plus ``day`` and ``zone``
        in the derived reads. Failure: ``InfraExceeded`` when disabled,
        per-project exhausted, shared exhausted, malformed, or oversize.
        """
        day = self._resolve_day(day)
        project = self._check_project(project)
        if (not isinstance(request_id, str) or not request_id
                or len(request_id) > MAX_REQUEST_ID_CHARS
                or any(unicodedata.category(char) == "Cc" for char in request_id)):
            raise Denied("Invalid budget request identity")
        if self.daily <= 0:
            raise InfraExceeded("Model calls are disabled: set limits.daily_requests explicitly")
        ledger = DayLedger(self.root, day)
        try:
            with lock(self.root / "budget.lock"), ledger.lock():
                ledger.recover()
                meta = ledger.meta()
                if not meta:
                    if ledger.counts()["shared"]:
                        raise Denied("Missing zone for charged day")
                    ledger.write_meta(self.timezone)
                    # Reap at the day boundary, not on every admission.
                    self.gc(active_day=day)
                known = ledger.has(project, request_id)
                if not known and self._over_bound(ledger, project, request_id):
                    raise _DayBoundExceeded()
                count = ledger.admit(project, request_id,
                                     daily=self.daily, shared_daily=self.shared_daily)
        except _DayBoundExceeded as exc:
            raise InfraExceeded("Budget day-file exceeds byte bound; inspect data/budget") from exc
        except InfraExceeded as exc:
            raise InfraExceeded(
                self._exhaustion_message(exc, project, self.timezone)) from exc
        except LimitExceeded as exc:
            raise InfraExceeded("Budget day-file exceeds byte bound; inspect data/budget") from exc
        except (Denied, OSError, ValueError, UnicodeError, RecursionError) as exc:
            raise self._malformed_message() from exc
        return count

    def _state(self, ledger: DayLedger) -> dict:
        """Return bounded derived counters, zone and counts size."""
        counts = ledger.counts()
        meta = ledger.meta()
        try:
            charged = ledger.log_path.stat().st_size > 0
        except FileNotFoundError:
            charged = False
        if charged != bool(counts["shared"]) or (charged and not meta):
            raise Denied("Incomplete charge ledger")
        try:
            size = ledger.counts_path.stat().st_size
        except OSError:
            size = 0
        # The empty scope names the shared aggregate, not a project.
        projects = {name: count for name, count in counts["projects"].items() if name}
        return {"present": charged,
                "shared": counts["shared"], "projects": projects,
                "zone": meta.get("zone", self.timezone), "bytes": size,
                "malformed": []}

    @staticmethod
    def _unavailable_state(timezone: str) -> dict:
        return {"present": False, "shared": 0, "projects": {}, "zone": timezone,
                "bytes": 0, "malformed": ["record-unreadable"]}

    def audit(self, *, day: str | None = None) -> dict:
        """Scope-correct structural diagnosis of one day's ledger.

        Schema: reports the shared day total against ``shared_daily`` plus
        each project's own count against ``daily``. ``day`` defaults to today
        and is validated like ``take``; any declared day may be diagnosed.
        Bounds: reads one day's bounded sidecars only, never the log.
        Trust: local operator state. Failure: never raises for I/O; structural problems are
        returned as ``malformed`` entries for the caller (doctor) to fail
        loudly on. Over-limit counts -- legitimate exhaustion or a later
        config reduction -- are reported as data, not corruption: only the
        ledger shape is judged here, never the policy values.
        """
        day = self._resolve_day(day)
        ledger = DayLedger(self.root, day)
        try:
            view = self._state(ledger)
        except (Denied, LimitExceeded, OSError, ValueError, UnicodeError, RecursionError):
            view = self._unavailable_state(self.timezone)
        projects = view["projects"]
        exhausted = sorted(name for name, count in projects.items()
                           if isinstance(count, int) and 0 < self.daily <= count)
        reaped = self.gc()
        return {"day": day, "zone": view["zone"], "shared_used": view["shared"],
                "shared_limit": self.shared_daily, "limit": self.daily,
                "projects": projects, "malformed": view["malformed"],
                "exhausted_projects": exhausted,
                "shared_exhausted": bool(self.shared_daily > 0
                                         and view["shared"] >= self.shared_daily),
                "bytes": view["bytes"], "reaped": reaped}

    def peek(self, project: str = "", *, day: str | None = None) -> dict:
        """Read one day's bounded budget counters without reaping or writing.

        ``day`` defaults to today and is validated like ``take``; any declared
        day may be read. Bounds: the ``<day>.counts.json`` sidecar up to
        ``day_file_bytes`` (``limits.budget_day_file_bytes``, default 4 MiB).
        Trust: local ledger only. Missing state reports zero counters;
        unsafe, oversized, malformed, or unreadable sidecars report
        ``status="unavailable"`` with no inferred counters. This method never
        calls ``gc`` and is suitable for read-only evidence projections.
        """
        project = self._check_project(project)
        day = self._resolve_day(day)
        ledger = DayLedger(self.root, day)
        empty = {"day": day, "zone": self.timezone, "used": 0, "limit": self.daily,
                 "shared_used": 0, "shared_limit": self.shared_daily,
                 "bytes": 0, "status": "absent"}
        unavailable = {"status": "unavailable", "project": project}
        try:
            root_info = self.root.lstat()
        except FileNotFoundError:
            return {**empty, "project": project}
        except OSError:
            return unavailable
        if not stat.S_ISDIR(root_info.st_mode) or stat.S_ISLNK(root_info.st_mode):
            return unavailable
        try:
            info = ledger.counts_path.lstat()
        except FileNotFoundError:
            info = None
        except OSError:
            return unavailable
        if (info is not None and (not stat.S_ISREG(info.st_mode)
                or info.st_nlink != 1 or info.st_size > self.day_file_bytes)):
            return unavailable
        if info is not None:
            try:
                data = safe_read(self.root, f"{day}.counts.json", self.day_file_bytes)
            except (Denied, LimitExceeded, OSError):
                return unavailable
            if len(data) > self.day_file_bytes:
                return unavailable
        try:
            view = self._state(ledger)
        except (Denied, LimitExceeded, OSError, ValueError, UnicodeError, RecursionError):
            return unavailable
        if view["malformed"]:
            return unavailable
        used = view["projects"].get(project, 0) if project else view["shared"]
        return {**empty, "status": "current" if view["present"] else "absent",
                "zone": view["zone"], "used": used, "shared_used": view["shared"],
                "bytes": view["bytes"], "project": project}

    def usage(self, project: str = "", *, day: str | None = None) -> dict:
        """Report per-project usage plus one day's shared total.

        Schema: ``project=""`` reports the shared aggregate as ``used``;
        a named project reports its own count as ``used``
        with ``limit`` as the per-project cap. Both shapes always carry
        ``shared_used``/``shared_limit``. ``day`` defaults to today and is
        validated like ``take``. Bounds: reads one day's bounded sidecars.
        Trust: local operator state. Failure: never raises for I/O; corrupt
        shapes read as empty.
        """
        project = self._check_project(project)
        day = self._resolve_day(day)
        ledger = DayLedger(self.root, day)
        try:
            view = self._state(ledger)
        except (Denied, LimitExceeded, OSError, ValueError, UnicodeError, RecursionError):
            view = self._unavailable_state(self.timezone)
        used = view["projects"].get(project, 0) if project else view["shared"]
        reaped = self.gc()
        return {"day": day, "zone": view["zone"], "used": used, "limit": self.daily,
                "shared_used": view["shared"], "shared_limit": self.shared_daily,
                "project": project, "bytes": view["bytes"], "reaped": reaped}
