"""Publish terminal heads and held wait-resolution proofs on declared queues.

The single records-locked intent binds the before/after records, routes and
messages. Recovery publishes only a committed head, withdrawing superseded
notices and their exact acknowledgements. Stopped conversion uses the same
routing, body and identity functions.
"""
from __future__ import annotations

import json
from contextlib import contextmanager

from .completion_evidence import VERIFIED_SNAPSHOT, recorded_policy
from .errors import Denied, LimitExceeded
from .kernel.queues import AckSource, QueueStore, allows
from .fs import DIGEST, canonical, digest, identifier, safe_read, sync_dir, write_json
from . import work_item_retirement
from .smoke_refs import record_lock
from .work_item_seed import ITEM_ID

INTENT_NAME = "work-notices-intent.json"
INTENT_MAX_BYTES = 1024
SOURCE = "work_item"
TERMINALS = ("done", "dropped")


UNKNOWN = ":unknown"
FIELDS = {"item": "string", "rev": "integer", "work_terminal": "string",
          "creator": "string", "detail": "string"}
RESOLUTION_FIELDS = {"item": "string", "rev": "integer", "work_resolution": "string",
                     "holder": "string"}


def _routes(store, marker, required, payload, minimum):
    from .work_items import MAX_REVISIONS
    for name, decl in store.queues.items():
        fields = decl.fields
        if marker not in fields:
            continue
        if ({k: f.type for k, f in fields.items() if f.required} != required
                or decl.name != name or decl.snapshot_refs or decl.publication_refs):
            raise Denied(f"Invalid work-notice schema for {name}")
        fields["rev"].validate(2)
        fields["rev"].validate(MAX_REVISIONS)
        for key, size in (("item", len("wi_") + 32), (payload, minimum)):
            field = fields[key]
            if field.values or (field.max is not None and field.max < size):
                raise Denied(f"Invalid work-notice {key} constraints for {name}")
        ack = store.queues.get(decl.ack_queue)
        if (decl.write != ("host",) or decl.remove != ("host",) or decl.replace
                or decl.retain_days or decl.retain_last is not None or not decl.until_ack
                or not ack or ack.retain_days or ack.retain_last is not None
                or ack.write != ("host",) or "host" not in ack.read
                or ack.remove != ("host",)):
            raise Denied(f"Queue {name} requires durable host-only notices and acknowledgements")
        yield name, decl


def notice_queues(store) -> dict:
    from .work_items import MAX_CLOSED_ROW_BYTES
    routes = dict(_routes(store, "work_terminal", FIELDS, "detail", MAX_CLOSED_ROW_BYTES))
    for name, decl in routes.items():
        fields = decl.fields
        statuses = fields["work_terminal"].values
        if not statuses or not set(statuses).issubset(TERMINALS):
            raise Denied(f"Queue {name} work_terminal must list done/dropped")
        for status in statuses:
            fields["work_terminal"].validate(status)
        for creator in fields["creator"].values:
            fields["creator"].validate(creator)
            if creator != UNKNOWN:
                identifier(creator)
        if not decl.wake or any(not role.startswith("role:") or role == "role:*"
                                or not allows(decl.read, role) for role in decl.wake):
            raise Denied(f"Queue {name} must wake concrete reader roles")
    return routes


def resolution_queues(store) -> dict:
    from .work_item_resolution import MAX_RESOLUTION_BYTES
    routes = dict(_routes(store, "work_resolution", RESOLUTION_FIELDS, "work_resolution", MAX_RESOLUTION_BYTES))
    holders = set()
    for name, decl in routes.items():
        field = decl.fields["holder"]
        if len(field.values) != 1:
            raise Denied(f"Queue {name} holder must name exactly one role")
        holder = identifier(field.values[0])
        field.validate(holder)
        if holder in holders:
            raise Denied(f"Duplicate work-resolution route for {holder}")
        holders.add(holder)
        expected = f"role:{holder}"
        if set(decl.read) != {"host", expected} or decl.wake != (expected,):
            raise Denied(f"Queue {name} must read host plus {expected} and wake exactly it")
    return routes


def message_id(queue: str, item_id: str, rev: int) -> str:
    """Deterministic 32-hex identity for one queue, item and revision."""
    if not isinstance(queue, str) or not queue:
        raise Denied("Invalid work-notice queue")
    if not isinstance(item_id, str) or ITEM_ID.fullmatch(item_id) is None:
        raise Denied("Invalid work-notice item identity")
    from .work_items import MAX_REVISIONS
    if type(rev) is not int or not 1 <= rev <= MAX_REVISIONS:
        raise Denied("Invalid work-notice revision")
    return digest(canonical(["work-notice-v1", queue, item_id, rev]))[:32]


def _creator(store, item):
    if (not isinstance(item, dict) or not isinstance(item.get("id"), str)
            or not ITEM_ID.fullmatch(item["id"])):
        raise Denied("Invalid work-notice item identity")
    creation = store._creation_record(item["id"])
    if creation is None:
        raise Denied("Work item has no immutable seed")
    if creation["kind"] == "imported":
        return None
    return identifier(creation["actor"])


def detail_payload(store, item: dict) -> dict:
    return _detail(store, item, _creator(store, item))


def _detail(store, item, creator):
    from .work_items import MAX_CLOSED_ROW_BYTES
    if not isinstance(item, dict) or item.get("status") not in TERMINALS:
        raise Denied("Work notice requires a terminal work item")
    _, row = store.closed_row(item)
    verification = None
    if item["status"] == "done" and recorded_policy(item) == VERIFIED_SNAPSHOT:
        proof = item.get("verification")
        if (not isinstance(proof, dict) or not isinstance(proof.get("code_digest"), str)):
            raise Denied("Closed done item lacks snapshot evidence")
        verification = {"sha256": digest(canonical(proof)),
                        "passed": True, "code_digest": proof["code_digest"]}
    row.update(event=f"{SOURCE}:{item['id']}:{item['rev']}", source=SOURCE,
               type=item["status"], terminal_at=item["updated_at"],
               transition=item.get("transition"), creator=creator,
               verification=verification)
    row["routing"] = "known" if creator is not None else "unknown"
    if len(canonical(row)) > MAX_CLOSED_ROW_BYTES:
        raise LimitExceeded("Work-item event exceeds row byte bound")
    return row


def _messages(store, queues, routes, item, creator):
    if item["status"] not in TERMINALS:
        return {}
    sender = creator if creator is not None else UNKNOWN
    body = None
    messages = {}
    for name, decl in routes.items():
        creators = decl.fields["creator"].values
        if (item["status"] not in decl.fields["work_terminal"].values
                or (creators and sender not in creators)):
            continue
        if body is None:
            body = {"item": item["id"], "rev": item["rev"], "work_terminal": item["status"],
                    "creator": sender, "detail": canonical(_detail(store, item, creator)).decode()}
        queues._body(decl, body)
        messages[name] = message_id(name, item["id"], item["rev"]), body
    return messages


def message_for(store, queue: str, item: dict):
    decl = notice_queues(store).get(queue)
    if not decl:
        raise Denied(f"Undeclared work-notice queue {queue!r}")
    return _messages(store, QueueStore(store.root, store.queues), {queue: decl},
                     item, _creator(store, item)).get(queue)


def _has_resolution(item) -> bool:
    return (isinstance(item, dict) and item.get("status") == "open"
            and "wait_resolution" in item)


def _resolution_messages(queues, routes, item):
    if _has_resolution(item):
        holder = item["holder"]
        for name, decl in routes.items():
            if decl.fields["holder"].values == (holder,):
                body = {"item": item["id"], "rev": item["rev"], "holder": holder,
                        "work_resolution": canonical(item["wait_resolution"]).decode()}
                queues._body(decl, body)
                return {name: (message_id(name, item["id"], item["rev"]), body)}
    return {}


def _request(name, mid, body):
    return dict(queue=name, id=mid, author="host", body=body, refs=[])


def _withdraw(queues, request):
    # Removing the source first closes settlement under the same queue lock
    # that checks Source.append's expected reference. The reverse index is
    # bounded by MAX_REFS and survives withdrawal while receipts refer to it.
    mid = request["id"]
    queues.remove(mid, actor="host", expected=request)
    source = AckSource.bind(request, queues.queues[request["queue"]].ack_queue)
    receipts = []
    with queues._locked():
        for _, queue, seq, _ in queues._referrer_entries(mid):
            if queue != source.ack_queue:
                continue
            row = queues._message(queue, seq)
            principal = row["body"].get("principal")
            if isinstance(principal, str) and principal.startswith("role:"):
                token = source.token(principal.removeprefix("role:"))
                if source.matches(row, principal, token):
                    receipts.append(row)
    for receipt in receipts:
        queues.remove(receipt["id"], actor="host", expected=receipt)


def _publish(queues, old, new):
    for name, (mid, body) in new.items():
        result = queues.append(name, body, actor="host", id=mid)
        if "body" not in result:
            raise Denied("Work-notice identity was already withdrawn")
    for name, (mid, body) in old.items():
        _withdraw(queues, _request(name, mid, body))


def _plan(store, previous, current):
    queues = QueueStore(store.root, store.queues)
    terminal = notice_queues(store) if any(i["status"] in TERMINALS for i in (previous, current)) else {}
    creator = _creator(store, current) if terminal else None

    def messages(item):
        if _has_resolution(item):
            result = _resolution_messages(queues, resolution_queues(store), item)
            if not result and item is current:
                raise Denied("Wait resolution has no matching delivery route")
            return result
        return _messages(store, queues, terminal, item, creator)

    old, new = messages(previous), messages(current)
    if not old and not new:
        return None
    # Each head has one payload regardless of subscriber count.
    recipients = {name: (decl.read, decl.wake, decl.ack_queue, name in old, name in new)
                  for name, decl in store.queues.items() if name in old or name in new}
    bodies = [next(iter(group.values()))[1] for group in (old, new) if group]
    intent = {"id": current["id"], "before": digest(canonical(previous)),
              "after": digest(canonical(current)), "plan": digest(canonical([bodies, recipients]))}
    return queues, old, new, intent


def _clear(store):
    (store.root / INTENT_NAME).unlink()
    sync_dir(store.root)


@contextmanager
def committing(store, previous, current):
    """Caller holds records.lock; queue locks never span the ledger commit."""
    plan = _plan(store, previous, current)
    if not plan:
        yield
        return
    queues, old, new, intent = plan
    with queues._locked():
        for name, (mid, body) in old.items():
            queues._removal_target(mid, _request(name, mid, body))
        for name, (mid, body) in new.items():
            result = queues._retry_append(_request(name, mid, body))
            if result is not None and "body" not in result:
                raise Denied("Work-notice identity was already withdrawn")
    write_json(store.root / INTENT_NAME, intent)
    yield
    _publish(queues, old, new)
    _clear(store)


def _pending(store):
    try:
        (store.root / INTENT_NAME).lstat()
        return True
    except FileNotFoundError:
        return False


def recover(store):
    if _pending(store):
        with record_lock(store.root):
            recover_locked(store)


def recover_locked(store):
    if not _pending(store):
        return
    raw = safe_read(store.root, INTENT_NAME, INTENT_MAX_BYTES)
    try:
        intent = json.loads(raw)
        if (not isinstance(intent, dict) or set(intent) != {"id", "before", "after", "plan"}
                or not ITEM_ID.fullmatch(intent["id"]) or canonical(intent) != raw
                or not all(DIGEST.fullmatch(intent[k]) for k in ("before", "after", "plan"))):
            raise ValueError
    except (ValueError, TypeError, RecursionError) as exc:
        raise Denied("Malformed work-notice intent") from exc
    item_id = intent["id"]
    revisions = store._recover_temporary_writes(item_id)
    retirement = {}
    previous = current = None
    for record in store._iter_chain(item_id, history_revisions=revisions, retirement=retirement):
        previous, current = current, record
    if retirement["record"] is not None:  # Sidecar supersedes rev 256, not 255.
        previous, current = current, work_item_retirement.project(current, retirement["record"])
    if digest(canonical(current)) != intent["before"]:
        plan = previous and _plan(store, previous, current)
        if not plan or plan[3] != intent:
            raise Denied("Work-notice intent disagrees with committed history or routing")
        queues, old, new, _ = plan
        _publish(queues, old, new)
    _clear(store)
