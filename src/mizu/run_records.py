"""Lifecycle evidence shared by admission, recovery and retention."""
import datetime as dt
import heapq
import os
import re
import stat
import time

from .config import BOUND_OUTCOME, is_outcome_name, recorded_finish_effects
from .errors import Denied
from .fs import DIGEST, ID, identifier, managed_directory, read_json

RUN_BYTES = 1024 * 1024
RUN_ID = re.compile(r"[0-9a-f]{32}\Z")
# Per-run envelopes carrying activity and usage. Presence alone is not
# terminal proof (e.g. a prepared result still needs publication).
RUN_RECORDS = ("result.json", "child.json", "error.json")


def recorded_roles(root, directory):
    """List existing role records, including retired roles, without following directory links."""
    try:
        if managed_directory(root, directory):
            for path in (root / directory).glob("*.json"):
                if ID.fullmatch(path.stem):
                    yield path.stem
    except (Denied, OSError):
        return


def _directory(info):
    return (stat.S_ISDIR(info.st_mode) and not getattr(info, "st_file_attributes", 0) & 0x400
            and not getattr(info, "st_reparse_tag", 0))


def real_run_directory(path):
    try:
        return _directory(path.lstat())
    except OSError:
        return False


def newest_runs(runs, limit, *, directories_only, since=float("-inf")):
    """Bound metadata to the newest window plus one truncation witness.

    Usage samples directories. Health also needs unsafe or unreadable entries
    to suppress an incomplete rate. Neither trusts metadata to authorize reads.
    """
    if not _directory(runs.lstat()):
        raise OSError("Unsafe runs directory")

    def candidates(entries):
        for entry in entries:
            try:
                info = entry.stat(follow_symlinks=False)
            except OSError:
                if not directories_only:
                    yield float("inf"), entry.name
                continue
            if info.st_mtime >= since and (not directories_only or _directory(info)):
                yield info.st_mtime, entry.name

    with os.scandir(runs) as entries:
        return heapq.nlargest(limit + 1, candidates(entries))


def matches_seal(snapshot, finish) -> bool:
    """Bind run evidence to the immutable finish, independent of today's policy."""
    if not isinstance(finish, dict):
        return False
    try:
        effects = recorded_finish_effects(finish)
    except Denied:
        return False
    if "bound" in finish and (finish["outcome"] != BOUND_OUTCOME or not is_outcome_name(finish["bound"])):
        return False
    return (effects == snapshot["finish_effects"]
            and all(isinstance(finish.get(key), str) and finish[key] == snapshot[key]
                    for key in ("summary", "state", "outcome"))
            and ("next_step" in finish) == ("next_step" in snapshot)
            and finish.get("next_step") == snapshot.get("next_step"))


def requires_successor(finish) -> bool:
    """A host yield freezes this obligation even if the writer is later revoked."""
    return "bound" not in finish and recorded_finish_effects(finish)["continuation"]



def stamp(value):
    if not isinstance(value, str):
        raise ValueError("missing timestamp")
    value = dt.datetime.fromisoformat(value)
    if value.tzinfo is None:
        raise ValueError("naive timestamp")
    return value.timestamp()


def run_id(value):
    if not isinstance(value, str) or RUN_ID.fullmatch(value) is None:
        raise Denied("Invalid local run reference")
    return value


def _start_time(run, started, clock):
    if (not isinstance(started, dict) or started.get("run") != run_id(run)
            or not isinstance(started.get("snapshot"), str)
            or not DIGEST.fullmatch(started["snapshot"])):
        raise Denied("Invalid run start")
    identifier(started["role"])
    value = started["started_at"]
    if not isinstance(value, str) or len(value) > 32:
        raise Denied("Invalid start timestamp")
    start = stamp(value)
    if start > clock:
        raise Denied("Run start is in the future")
    return start


def isolated_child_start(directory):
    """A child with no live loan owns only a disposable input copy."""
    started = read_json(directory / "started.json", None, max_bytes=RUN_BYTES)
    if not isinstance(started, dict) or "workspace" in started or "delegation" in started:
        return False
    try:
        _start_time(directory.name, started, time.time())
        return run_id(started["parent_run"]) != directory.name
    except (ValueError, KeyError, TypeError, Denied, OverflowError):
        return False


def require_unit_start(started, run, role, snapshot=None):
    """Only a valid top-level start can establish workspace ownership."""
    try:
        _start_time(run, started, time.time())
    except (ValueError, KeyError, TypeError, Denied, OverflowError) as exc:
        raise Denied("Invalid unit start") from exc
    if ("parent_run" in started or started["role"] != role
            or (snapshot is not None and started["snapshot"] != snapshot)):
        raise Denied("Unit start binding mismatch")


def writer_start(store, run, role, base=None, *, optional=False):
    directory = store.root / "runs" / run_id(run)
    try:
        if not stat.S_ISDIR(directory.lstat().st_mode):
            raise Denied("Invalid writer run directory")
    except FileNotFoundError:
        if optional:
            return directory, None
        raise Denied("Invalid unit start") from None
    missing = object()
    started = read_json(directory / "started.json", missing, max_bytes=RUN_BYTES)
    if optional and started is missing:
        return directory, None
    require_unit_start(started, run, role, base)
    return directory, started


def writer_records(directory):
    """Read the complete writer evidence set; only absence means missing."""
    missing = object()
    records = {}
    for name in RUN_RECORDS:
        try:
            record = read_json(directory / name, missing, max_bytes=RUN_BYTES)
        except ValueError as exc:
            raise Denied(f"Invalid writer record: {name}") from exc
        if record is missing:
            continue
        if not isinstance(record, dict) or name == "child.json":
            raise Denied(f"Invalid writer record: {name}")
        records[name] = record
    return records


def valid_envelopes(run, started, records, clock, *, prepared=False):
    """Validate terminal evidence, or the pre-rewrite state when requested.

    This proves run lifecycle, not publication or settlement of delivery effects.
    """
    try:
        start = _start_time(run, started, clock)
        child = "parent_run" in started
        if child and run_id(started["parent_run"]) == run:
            return False
        envelopes = {name: record for name, record in records.items() if record is not None}
        if prepared:
            # An interruption can be durable before its result rewrite.
            if (child or envelopes.get("result.json", {}).get("status") != "prepared"
                    or ("error.json" in envelopes and envelopes["error.json"].get("status") != "interrupted")):
                return False
        elif len(envelopes) > 1:
            # Runtime may record an error then rewrite its result by merging
            # that same error. No other pair of terminal envelopes is emitted
            # by a consistent successful or interrupted lifecycle.
            if set(envelopes) != {"result.json", "error.json"} or child:
                return False
            error, result = envelopes["error.json"], envelopes["result.json"]
            if (error.get("status") != "interrupted" or result.get("status") != "interrupted"
                    or any(key not in result or result[key] != value for key, value in error.items())):
                return False
        absent = object()
        for name, record in envelopes.items():
            if (record.get("run") != run or record.get("role") != started["role"]
                    or record.get("continuation", absent) != started.get("continuation", absent)
                    or not start <= stamp(record.get("finished_at")) <= clock):
                return False
            if child:
                if (name == "result.json" or record.get("parent_run") != started["parent_run"]
                        or record.get("snapshot") != started["snapshot"]):
                    return False
            elif name == "child.json" or "parent_run" in record:
                return False
            # Only a result carries a seal. Merging an error must never
            # replace it, even with another otherwise valid finish.
            if name == "error.json" and "finish" in record:
                return False
            status = record.get("status")
            if name == "error.json" or (name == "result.json" and status in ("interrupted", "bounded")):
                if status not in ("interrupted", "bounded") or not isinstance(record.get("error"), str):
                    return False
            elif name == "child.json":
                if status == "bounded":
                    if record.get("bound") not in ("deadline", "drain", "requests", "tools"):
                        return False
                elif status != "completed" or "bound" in record:
                    return False
                if not isinstance(record.get("answer"), str):
                    return False
            elif name == "result.json" and (prepared or status in ("completed", "waiting")):
                # Prepared is recoverable intermediate evidence: publication
                # and post-processing have not yet completed.
                finish = record.get("finish")
                if finish is not None:
                    if (not isinstance(record.get("snapshot"), str)
                            or not DIGEST.fullmatch(record["snapshot"])):
                        return False
                    if (not isinstance(finish, dict) or not is_outcome_name(finish.get("outcome"))
                            or not isinstance(finish.get("summary"), str)
                            or not isinstance(finish.get("state"), str)):
                        return False
                elif not (status == "waiting" and isinstance(record.get("selection"), dict)
                          and "profile" in record["selection"]
                          and record["selection"]["profile"] in (None, "")):
                    return False
            else:
                return False
        return bool(envelopes)
    except (ValueError, KeyError, TypeError, Denied, OverflowError):
        return False


def writer_terminal(store, started, records, *, publishing=None):
    """Validate the whole writer transaction, returning only a terminal result.

    Publication requires a lone prepared result for the stored candidate.
    Recovery also accepts interruptions and never treats preparation as final.
    """
    result = records.get("result.json")
    prepared = result is not None and result.get("status") == "prepared"
    if publishing is not None and (not prepared or "error.json" in records
                                   or result.get("snapshot") != publishing["id"]):
        raise Denied("Publication requires an exact prepared source")
    if records and not valid_envelopes(started["run"], started, records, time.time(), prepared=prepared):
        raise Denied("Invalid writer lifecycle evidence")
    if result is None:
        return None
    snapshot_id = result.get("snapshot")
    if not isinstance(snapshot_id, str) or not DIGEST.fullmatch(snapshot_id):
        raise Denied("Invalid writer result snapshot")
    if snapshot_id == started["snapshot"]:
        if result.get("finish") is not None:
            raise Denied("Writer output snapshot is missing")
    else:
        snapshot = publishing if publishing is not None else store.get(snapshot_id)
        if (snapshot.get("run") != started["run"] or snapshot.get("author") != started["role"]
                or snapshot.get("parent") != started["snapshot"]
                or not matches_seal(snapshot, result.get("finish"))):
            raise Denied("Writer output seal binding mismatch")
    return None if prepared else result
