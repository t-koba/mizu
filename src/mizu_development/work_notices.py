"""Publish terminal heads and held wait-resolution proofs on declared queues.

The single records-locked intent binds the before/after records, routes and
messages. Recovery publishes only a committed head, withdrawing superseded
notices and their exact acknowledgements. The stopped builder uses the same
routing, body and identity functions.
"""
from __future__ import annotations

import json
from contextlib import contextmanager

from mizu.errors import Denied
from mizu.fs import DIGEST, canonical, digest, safe_read, sync_dir, write_json
from mizu.kernel.queues import AckSource, QueueStore
from mizu.smoke_refs import record_lock

from . import notices
from .creation import ITEM_ID

INTENT_NAME = "work-notices-intent.json"
INTENT_MAX_BYTES = 1024


def message_id(queue: str, item_id: str, rev: int) -> str:
    """Deterministic 32-hex identity for one queue, item and revision."""
    if not isinstance(queue, str) or not queue:
        raise Denied("Invalid work-notice queue")
    if not isinstance(item_id, str) or ITEM_ID.fullmatch(item_id) is None:
        raise Denied("Invalid work-notice item identity")
    from mizu_development.work_history import MAX_REVISIONS
    if type(rev) is not int or not 1 <= rev <= MAX_REVISIONS:
        raise Denied("Invalid work-notice revision")
    return digest(canonical(["work-notice-v1", queue, item_id, rev]))[:32]


def bind(queues, item, bodies):
    """Validate the selected bodies and bind identities to the actual head."""
    result = {}
    for name, body in bodies.items():
        queues._body(queues._decl(name), body)
        result[name] = message_id(name, item["id"], item["rev"]), body
    return result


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
    before, after = notices.changes(store, previous, current)
    old = bind(queues, previous, before)
    new = bind(queues, current, after)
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
    store._recover_history()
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
    retirement = {}
    previous = current = None
    for record in store._iter_chain(item_id, retirement=retirement):
        previous, current = current, record
    if retirement["record"] is not None:  # Retirement supersedes rev 256, not 255.
        previous, current = current, retirement["head"]
    if digest(canonical(current)) != intent["before"]:
        plan = previous and _plan(store, previous, current)
        if not plan or plan[3] != intent:
            raise Denied("Work-notice intent disagrees with committed history or routing")
        queues, old, new, _ = plan
        _publish(queues, old, new)
    _clear(store)
