"""Per-project request admission with an optional shared day total."""
from __future__ import annotations

import datetime as dt
import shutil
import stat
import sys
import unicodedata
from pathlib import Path

from .charge_ledger import (
    INTEGER_LIMIT, MAX_REQUEST_ID_CHARS, Charge, DayLedger, charge_line,
)
from .config import Limits, resolve_timezone
from .errors import Denied, InfraExceeded, LimitExceeded
from .fs import canonical, digest, identifier, loads_finite, lock, safe_read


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

    # Every state file belonging to one budget day. The legacy day file is
    # ``.json``; the append-only ledger contributes its log, sidecars, id
    # index directory and lock. All share the same ``YYYY-MM-DD`` prefix.
    _DAY_SUFFIXES = (".json", ".charges", ".charges.lock", ".counts.json",
                     ".offset.json", ".meta.json", ".ids")

    def gc(self, *, keep_days: int | None = None) -> int:
        """Remove expired days' files (legacy and ledger). Best-effort.

        Schema/bounds: a day is ``YYYY-MM-DD`` in the configured zone and all
        its state files (``.json``, ``.charges``, ``.counts.json``,
        ``.offset.json``, ``.meta.json``, ``.ids/``, ``.charges.lock``) share
        that prefix. ``keep_days`` defaults to the operator-selected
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
                if stale:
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
    def _malformed(record) -> list[str]:
        if not isinstance(record, dict):
            return ["record-must-be-object"]
        malformed: list[str] = []
        requests = record.get("requests", [])
        if not isinstance(requests, list):
            malformed.append("requests-must-be-list")
        elif any(not isinstance(entry, str) for entry in requests):
            malformed.append("requests-entries-must-be-strings")
        projects = record.get("projects", {})
        if not isinstance(projects, dict):
            malformed.append("projects-must-be-object")
        else:
            for name, entries in projects.items():
                if not isinstance(name, str) or not isinstance(entries, list):
                    malformed.append(f"project-{name}-must-be-list")
                elif any(not isinstance(entry, str) for entry in entries):
                    malformed.append(f"project-{name}-entries-must-be-strings")
        if not malformed:
            if "requests" not in record:
                malformed.append("requests-key-missing")
            else:
                valid_total = sum(len(entries) for name, entries in projects.items()
                                  if isinstance(name, str) and isinstance(entries, list)
                                  and all(isinstance(entry, str) for entry in entries))
                if len(requests) < valid_total:
                    malformed.append("requests-shorter-than-project-totals")
        return malformed

    @staticmethod
    def _split(record: dict) -> tuple[list, dict]:
        requests = record.get("requests", [])
        if not isinstance(requests, list):
            requests = []
        projects = record.get("projects", {})
        if not isinstance(projects, dict):
            projects = {}
        clean: dict[str, list] = {}
        for name, entries in projects.items():
            if isinstance(name, str) and isinstance(entries, list):
                clean[name] = entries
        return requests, clean

    def _retire_legacy(self, day: str) -> None:
        """Unlink a converted day's legacy file at its one known path.

        Caller holds ``budget.lock`` and the ledger lock. Best-effort: an
        already-removed file (a prior conversion or a restart) is expected,
        and no I/O error fails admission. No directory scan is involved.
        """
        try:
            (self.root / f"{day}.json").unlink()
        except OSError:
            pass

    def _convert_legacy(self, ledger: DayLedger, zone: str) -> None:
        """Fold an unconverted legacy day file into the log exactly once.

        Caller holds ``budget.lock`` and the ledger lock. The record is read
        without rewriting it. The zone and the conversion marker are published
        together only after every legacy charge is durable, so an interrupted
        conversion replays idempotently and a failed one leaves no ledger state.
        Once the marker is durable the legacy file is retired at its known path;
        a restart between the two is covered by ``take``.
        """
        name = f"{ledger.day}.json"
        try:
            (self.root / name).lstat()
        except FileNotFoundError:
            return
        except OSError as exc:
            raise self._malformed_message() from exc
        try:
            data = safe_read(self.root, name, self.day_file_bytes)
        except FileNotFoundError:
            return
        except LimitExceeded as exc:
            raise _DayBoundExceeded() from exc
        except (Denied, OSError) as exc:
            raise self._malformed_message() from exc
        try:
            record = loads_finite(data)
            marker = digest(canonical(record))
        except (ValueError, UnicodeError, RecursionError) as exc:
            raise self._malformed_message() from exc
        if self._malformed(record):
            raise self._malformed_message()
        requests, projects = self._split(record)
        owner: dict[str, str] = {}
        for project, entries in projects.items():
            for request in entries:
                owner.setdefault(request, project)
        for request in requests:
            ledger.admit(owner.get(request, ""), request, daily=INTEGER_LIMIT)
        ledger.write_meta(zone, legacy=marker)
        self._retire_legacy(ledger.day)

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
        project name (``""`` keeps the legacy shared-only accounting used by
        unit callers). Bounds: per-project count below ``daily``; shared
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
        per-project exhausted, shared exhausted, malformed, or oversize; an
        unconverted legacy file is folded into the ledger once and retired;
        a leftover from a restart is retired on the next admission.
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
                new_day = not meta
                if not meta.get("legacy"):
                    self._convert_legacy(ledger, meta.get("zone", self.timezone))
                meta = ledger.meta()
                if not meta:
                    ledger.write_meta(self.timezone)
                elif meta.get("legacy"):
                    # A restart between the durable marker and its unlink can
                    # leave the converted file behind; retire it under this
                    # lock. Reads already ignore it once the marker is durable.
                    self._retire_legacy(day)
                if new_day:
                    # Reap at the day boundary, not on every admission.
                    self.gc()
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

    def _legacy_view(self, day: str, *, bounded: bool) -> dict:
        """Read an unconverted legacy day file without ever rewriting it.

        ``bounded`` uses the operator's peek byte budget; derived reads that
        diagnose state use the historical unbounded read. The result carries
        the derived counters, the byte size and any structural reasons.
        """
        name = f"{day}.json"
        maximum = self.day_file_bytes if bounded else sys.maxsize
        empty = {"present": False, "shared": 0, "projects": {}, "bytes": 0,
                 "malformed": []}
        try:
            (self.root / name).lstat()
            data = safe_read(self.root, name, maximum)
        except FileNotFoundError:
            return empty
        except (Denied, LimitExceeded, OSError):
            return {**empty, "present": True, "malformed": ["record-unreadable"]}
        try:
            record = loads_finite(data)
        except (ValueError, UnicodeError, RecursionError):
            return {**empty, "present": True, "bytes": len(data),
                    "malformed": ["record-unreadable"]}
        reasons = self._malformed(record)
        requests, projects = self._split(record) if isinstance(record, dict) else ([], {})
        return {"present": True, "shared": len(requests),
                "projects": {name: len(entries) for name, entries in projects.items()},
                "bytes": len(data), "malformed": reasons}

    def _state(self, ledger: DayLedger, *, bounded: bool = False) -> dict:
        """Return one day's derived counters, zone and byte size.

        Ledger sidecars are the system of record; a legacy file is consulted
        only while no conversion has been recorded and no charge is present.
        Raises ``Denied``/``LimitExceeded`` on unsafe ledger state so callers
        choose their own failure shape.
        """
        counts = ledger.counts()
        meta = ledger.meta()
        try:
            size = ledger.counts_path.stat().st_size
        except OSError:
            size = 0
        # The empty scope names the shared aggregate, not a project; keep the
        # derived project map in the public shape used before the cutover.
        projects = {name: count for name, count in counts["projects"].items() if name}
        view = {"present": bool(counts["shared"] or ledger.log_path.exists()),
                "shared": counts["shared"], "projects": projects,
                "zone": meta.get("zone", self.timezone), "bytes": size,
                "malformed": []}
        if meta.get("legacy") or view["present"]:
            return view
        legacy = self._legacy_view(ledger.day, bounded=bounded)
        if not legacy["present"]:
            return view
        view.update({key: legacy[key] for key in ("present", "shared", "projects", "bytes", "malformed")})
        return view

    @staticmethod
    def _unavailable_state(timezone: str) -> dict:
        return {"present": False, "shared": 0, "projects": {}, "zone": timezone,
                "bytes": 0, "malformed": ["record-unreadable"]}

    def audit(self, *, day: str | None = None) -> dict:
        """Scope-correct structural diagnosis of one day's ledger.

        Schema: reports the shared day total against ``shared_daily`` plus
        each project's own count against ``daily``. ``day`` defaults to today
        and is validated like ``take``; any declared day may be diagnosed.
        Bounds: reads one day's bounded sidecars only, never the log; a still
        unconverted legacy file is read without rewriting it. Trust: local
        operator state. Failure: never raises for I/O; structural problems are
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
            view = self._state(ledger, bounded=True)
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

        Schema: ``project=""`` reports the shared aggregate as ``used``
        (legacy shape); a named project reports its own count as ``used``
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
