"""Lifecycle evidence shared by admission, recovery and retention."""
import datetime as dt
import re

from .config import is_outcome_name
from .errors import Denied
from .fs import DIGEST, identifier

RUN_ID = re.compile(r"[0-9a-f]{32}\Z")
# Per-run envelopes carrying activity and usage. Presence alone is not
# terminal proof (e.g. a prepared result still needs publication).
RUN_RECORDS = ("result.json", "child.json", "error.json")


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


def valid_envelopes(run, started, records, clock, *, prepared=False):
    """Accept terminal evidence only, or a lone prepared result when requested.

    This proves run lifecycle, not publication or settlement of delivery effects.
    """
    try:
        if (not started or started.get("run") != run or not RUN_ID.fullmatch(run)
                or not isinstance(started.get("snapshot"), str)
                or not DIGEST.fullmatch(started["snapshot"])):
            return False
        identifier(started["role"])
        start = stamp(started["started_at"])
        if start > clock:
            return False
        child = "parent_run" in started
        if child and run_id(started["parent_run"]) == run:
            return False
        envelopes = {name: record for name, record in records.items() if record is not None}
        if prepared and (set(envelopes) != {"result.json"} or envelopes["result.json"].get("status") != "prepared"):
            return False
        if len(envelopes) > 1:
            # Runtime may record an error then rewrite its result by merging
            # that same error. No other pair of terminal envelopes is emitted
            # by a consistent successful or interrupted lifecycle.
            if set(envelopes) != {"result.json", "error.json"} or child:
                return False
            error, result = envelopes["error.json"], envelopes["result.json"]
            if (error.get("status") != "interrupted" or result.get("status") != "interrupted"
                    or any(key not in result or result[key] != value for key, value in error.items())):
                return False
        for name, record in envelopes.items():
            if (record.get("run") != run or record.get("role") != started["role"]
                    or not start <= stamp(record.get("finished_at")) <= clock):
                return False
            if child:
                if (name == "result.json" or record.get("parent_run") != started["parent_run"]
                        or record.get("snapshot") != started["snapshot"]):
                    return False
            elif name == "child.json" or "parent_run" in record:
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
