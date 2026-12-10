"""Userland terminal-receipt reader for queue-backed work events.

The store's ``event_delivery`` summary is built from exact per-role receipts
written after a successful finish.  A queue-backed summary needs the same
separate fact: reading a terminal event from the ``work`` queue records
delivery, not acknowledgement, and cannot say which role subscribed to that
status or source route.  This module defines and validates that fact without
writing anything or touching the store.

A terminal event is the exact ``kind=transition`` body, or the retirement
completion body, whose ``status`` is ``done`` or ``dropped``; the item-seed
``creator`` supplies the ``own`` route
that the converted chain now carries.  A receipt is a host-authored message
with exactly ``role``, ``source`` (``work_item``), the exact
``work_item:<id>:<rev>`` identity, the SHA-256 digest of the canonical terminal
body, and ``acknowledged_at``.  The digest is over compact UTF-8 JSON with
sorted keys, no trailing newline and no NaN/Infinity.

The reader validates every supplied receipt against its established terminal
payload before applying each role's current subscription and source route, and
reports missing receipts as pending. A malformed receipt, a duplicate receipt,
a receipt for an event the replay cannot establish, or a digest that does not
bind the terminal body refuses the whole report as unsupported with incomplete
coverage; it never becomes pending. The reader reports only the supplied replay
(`coverage="replayed_terminal_events_only"`) and keeps
`source_coverage_proved=false`; it does not claim source-wide coverage.
Valid receipts for events no longer selected by the role's current route drop
out, so an unsubscribe or source change does not keep them in the count.  Queue delivery remains a separate read fact.

The read-only CLI takes ``--terminals`` (JSON lines of ``{payload, creator}``),
``--receipts`` (JSON lines of receipt bodies) and ``--roles`` (a JSON object of
role to ``{actions, sources}``), prints one report and exits nonzero when the
report is unsupported.  It reads bounded files and writes nothing.
"""
from __future__ import annotations

import argparse
import datetime
import hashlib
import json
import re
from pathlib import Path

SOURCE = "work_item"
ACTIONS = ("done", "dropped")
MAX_INPUT_BYTES = 4 * 1024 * 1024
IDENTIFIER = re.compile(r"[a-z0-9][a-z0-9_-]{0,62}\Z")
ITEM = re.compile(r"wi_[0-9a-f]{32}\Z")
EVENT = re.compile(r"work_item:(wi_[0-9a-f]{32}):([1-9][0-9]{0,2})\Z")
DIGEST = re.compile(r"[0-9a-f]{64}\Z")
RECEIPT_FIELDS = frozenset({"role", "source", "event", "digest", "acknowledged_at"})


class ReceiptError(ValueError):
    """A receipt, terminal event or subscription cannot be established."""


def _bounded(exc: BaseException) -> str:
    text = str(exc).strip() or exc.__class__.__name__
    return text[:512]


def identity(payload: object) -> str:
    """Return the exact ``work_item:<id>:<rev>`` identity of a terminal body."""
    if not isinstance(payload, dict):
        raise ReceiptError("terminal payload is not an object")
    item, rev, status = payload.get("item"), payload.get("rev"), payload.get("status")
    if not isinstance(item, str) or ITEM.fullmatch(item) is None:
        raise ReceiptError("terminal payload has an invalid item id")
    if type(rev) is not int or not 1 <= rev <= 256:
        raise ReceiptError("terminal payload has an invalid revision")
    if status not in ACTIONS:
        raise ReceiptError("terminal payload is not done or dropped")
    if payload.get("kind") not in ("transition", "completion"):
        raise ReceiptError("terminal payload is not a terminal event")
    return f"{SOURCE}:{item}:{rev}"


def canonical(payload: object) -> bytes:
    """Encode the exact terminal body as the digest input."""
    try:
        encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True,
                             separators=(",", ":"), allow_nan=False)
        return encoded.encode("utf-8")
    except (ValueError, TypeError, RecursionError, UnicodeError) as exc:
        raise ReceiptError("terminal payload cannot be encoded: " + _bounded(exc)) from None


def digest(payload: object) -> str:
    """Digest the exact terminal body, not a preview or a projection."""
    return hashlib.sha256(canonical(payload)).hexdigest()


def _instant(value: object) -> None:
    if not isinstance(value, str) or not 1 <= len(value) <= 64:
        raise ReceiptError("receipt acknowledgement time is invalid")
    try:
        parsed = datetime.datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise ReceiptError("receipt acknowledgement time is invalid") from None
    if parsed.tzinfo is None:
        raise ReceiptError("receipt acknowledgement time has no timezone")


def _creator(value: object) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or IDENTIFIER.fullmatch(value) is None:
        raise ReceiptError("terminal creator is invalid")
    return value


def build_receipt(role: str, payload: object, acknowledged_at: str) -> dict:
    """Build one exact receipt body for a host to author after a finish."""
    if not isinstance(role, str) or IDENTIFIER.fullmatch(role) is None:
        raise ReceiptError("receipt role is invalid")
    event = identity(payload)
    _instant(acknowledged_at)
    return {"role": role, "source": SOURCE, "event": event,
            "digest": digest(payload), "acknowledged_at": acknowledged_at}


def _terminal_events(terminals: object) -> dict[str, tuple[dict, str | None]]:
    if not isinstance(terminals, list):
        raise ReceiptError("terminals are not a list")
    found: dict[str, tuple[dict, str | None]] = {}
    for row in terminals:
        if not isinstance(row, dict) or set(row) != {"payload", "creator"}:
            raise ReceiptError("terminal row has an unexpected shape")
        payload = row["payload"]
        event = identity(payload)
        creator = _creator(row["creator"])
        if event in found:
            raise ReceiptError("duplicate terminal event")
        found[event] = (payload, creator)
    return found


def _receipts(receipts: object,
              established: dict[str, tuple[dict, str | None]]) -> dict[tuple[str, str], str]:
    if not isinstance(receipts, list):
        raise ReceiptError("receipts are not a list")
    found: dict[tuple[str, str], str] = {}
    for row in receipts:
        if not isinstance(row, dict) or set(row) != RECEIPT_FIELDS:
            raise ReceiptError("receipt has an unexpected shape")
        role, source, event, receipt_digest, acknowledged_at = (
            row["role"], row["source"], row["event"], row["digest"], row["acknowledged_at"])
        if not isinstance(role, str) or IDENTIFIER.fullmatch(role) is None:
            raise ReceiptError("receipt role is invalid")
        if source != SOURCE:
            raise ReceiptError("receipt source is invalid")
        if not isinstance(event, str) or EVENT.fullmatch(event) is None:
            raise ReceiptError("receipt event identity is invalid")
        if not isinstance(receipt_digest, str) or DIGEST.fullmatch(receipt_digest) is None:
            raise ReceiptError("receipt digest is invalid")
        _instant(acknowledged_at)
        if event not in established:
            raise ReceiptError("receipt event cannot be established")
        payload, _creator = established[event]
        if receipt_digest != digest(payload):
            raise ReceiptError("receipt digest does not bind its event")
        key = (role, event)
        if key in found:
            raise ReceiptError("duplicate receipt")
        found[key] = receipt_digest
    return found


def _roles(subscriptions: object) -> dict[str, tuple[tuple[str, ...], str]]:
    if not isinstance(subscriptions, dict):
        raise ReceiptError("subscriptions are not an object")
    result = {}
    for role, config in subscriptions.items():
        if not isinstance(role, str) or IDENTIFIER.fullmatch(role) is None:
            raise ReceiptError("subscription role is invalid")
        if not isinstance(config, dict) or set(config) != {"actions", "sources"}:
            raise ReceiptError("subscription has an unexpected shape")
        actions, sources = config["actions"], config["sources"]
        if (not isinstance(actions, (list, tuple))
                or any(not isinstance(action, str) for action in actions)
                or len(set(actions)) != len(actions)
                or any(action not in ACTIONS for action in actions)):
            raise ReceiptError("subscription actions are invalid")
        if sources not in ("own", "any"):
            raise ReceiptError("subscription source is invalid")
        result[role] = (tuple(actions), sources)
    return result


def _lanes(established, receipt_map, roles):
    """Yield current role/event lanes with their exact receipt digest or None."""
    for role, (actions, sources) in sorted(roles.items()):
        for event in sorted(established):
            payload, creator = established[event]
            if payload["status"] not in actions:
                continue
            if sources == "own" and creator != role:
                continue
            receipt_digest = receipt_map.get((role, event))
            yield role, event, payload, receipt_digest


def summarize(terminals: object, receipts: object, subscriptions: object) -> dict:
    """Match receipts to replayed terminals; raise on any unsupported fact."""
    established = _terminal_events(terminals)
    receipt_map = _receipts(receipts, established)
    roles = _roles(subscriptions)
    result = {role: {"pending": [], "pending_count": 0,
                     "acknowledged": [], "acknowledged_count": 0}
              for role in sorted(roles)}
    for role, event, _payload, receipt_digest in _lanes(established, receipt_map, roles):
        lane = "pending" if receipt_digest is None else "acknowledged"
        result[role][lane].append(event)
        result[role][lane + "_count"] += 1
    return {"supported": True, "coverage": "replayed_terminal_events_only",
            "source_coverage_proved": False, "roles": result}


def plan_receipts(terminals: object, receipts: object, subscriptions: object,
                  acknowledged_at: object) -> list[dict]:
    """Return exact missing receipts for current lanes; never write them."""
    _instant(acknowledged_at)
    established = _terminal_events(terminals)
    receipt_map = _receipts(receipts, established)
    roles = _roles(subscriptions)
    return [build_receipt(role, payload, acknowledged_at)
            for role, _event, payload, receipt_digest
            in _lanes(established, receipt_map, roles)
            if receipt_digest is None]


def plan(terminals: object, receipts: object, subscriptions: object,
         acknowledged_at: object) -> dict:
    """Fail closed and return a read-only plan of the missing receipts."""
    try:
        planned = plan_receipts(terminals, receipts, subscriptions, acknowledged_at)
    except ReceiptError as exc:
        return {"supported": False, "coverage": "incomplete",
                "source_coverage_proved": False, "error": _bounded(exc)}
    return {"supported": True, "coverage": "missing_receipts_for_current_lanes",
            "source_coverage_proved": False, "receipts": planned}


def report(terminals: object, receipts: object, subscriptions: object) -> dict:
    """Fail closed: malformed or ambiguous facts are never reported as pending."""
    try:
        return summarize(terminals, receipts, subscriptions)
    except ReceiptError as exc:
        return {"supported": False, "coverage": "incomplete",
                "source_coverage_proved": False, "error": _bounded(exc)}


def _input_text(path: Path, label: str) -> str:
    try:
        info = path.stat()
        if info.st_size > MAX_INPUT_BYTES:
            raise ReceiptError(f"{label} exceeds its byte bound")
        # The opened file may have grown since stat; enforce the limit on read.
        with path.open("rb") as stream:
            raw = stream.read(MAX_INPUT_BYTES + 1)
    except OSError as exc:
        raise ReceiptError(f"{label} is unreadable: {_bounded(exc)}") from None
    if len(raw) > MAX_INPUT_BYTES:
        raise ReceiptError(f"{label} exceeds its byte bound")
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        raise ReceiptError(f"{label} is not UTF-8") from None


def _json_input(path: Path, label: str) -> object:
    text = _input_text(path, label)
    try:
        return json.loads(text)
    except (ValueError, RecursionError):
        raise ReceiptError(f"{label} is not valid JSON") from None


def _jsonl_input(path: Path, label: str) -> list:
    rows = []
    for line in _input_text(path, label).split("\n"):
        if not line.strip():
            continue
        try:
            rows.append(json.loads(line))
        except (ValueError, RecursionError):
            raise ReceiptError(f"{label} is not valid JSON lines") from None
    return rows


def main(argv: list[str] | None = None) -> int:
    """Read terminal, receipt and role inputs; print one report or plan; never write."""
    parser = argparse.ArgumentParser(
        prog="work_receipts.py",
        description="Match or plan host-authored receipts for replayed terminal events.")
    parser.add_argument("--terminals", required=True, metavar="PATH",
                        help="JSON lines of {payload, creator} terminal rows")
    parser.add_argument("--receipts", required=True, metavar="PATH",
                        help="JSON lines of receipt bodies")
    parser.add_argument("--roles", required=True, metavar="PATH",
                        help="JSON object of role to {actions, sources}")
    parser.add_argument("--plan", action="store_true",
                        help="Print the exact missing receipts for current lanes")
    parser.add_argument("--acknowledged-at", metavar="TIME", default=None,
                        help="Host acknowledgement time for --plan (timezone-aware ISO)")
    args = parser.parse_args(argv)
    try:
        terminals = _jsonl_input(Path(args.terminals), "terminals")
        receipts = _jsonl_input(Path(args.receipts), "receipts")
        roles = _json_input(Path(args.roles), "roles")
        if args.plan:
            if args.acknowledged_at is None:
                raise ReceiptError("--plan requires --acknowledged-at")
            result = plan(terminals, receipts, roles, args.acknowledged_at)
        else:
            if args.acknowledged_at is not None:
                raise ReceiptError("--acknowledged-at requires --plan")
            result = report(terminals, receipts, roles)
    except ReceiptError as exc:
        result = {"supported": False, "coverage": "incomplete",
                  "source_coverage_proved": False, "error": _bounded(exc)}
    print(json.dumps(result, ensure_ascii=True, sort_keys=True, allow_nan=False))
    return 0 if result.get("supported") is True else 1


if __name__ == "__main__":
    raise SystemExit(main())
