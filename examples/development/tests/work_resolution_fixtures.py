"""Shared archival fixtures for Stage-3 work resolution tests."""
import json

import work_records
import work_view
from mizu.fs import canonical


def append_archival_waiter(store, item, wait, *, holder, sealed=True):
    """Append one host-authored, blocked waiter chain, optionally stopping before its seal."""
    bodies = [
        {"kind": "item", "item": item, "rev": 1, "status": "open", "title": "Example",
         "created_at": "2035-01-01T00:00:00+00:00"},
        {"kind": "transition", "item": item, "rev": 2, "status": "blocked",
         "title": "Example", "holder": holder, "reason": "Wait"},
        {"kind": "wait", "item": item, "rev": 2, "status": "blocked",
         "title": "Example", "body": json.dumps(wait)},
    ]
    rows = archive_rows(bodies)
    for event in rows if sealed else rows[:-1]:
        store.append("work", actor="host", **event)
    return rows[-2]["id"]


def archive_rows(bodies, *, native_digest=None):
    """Link already declared queue bodies and seal the last event."""
    events = []
    for body in bodies:
        refs = [events[-1]["id"]] if events else []
        event_id = work_records.chain_message_id_v5(body["item"], body["rev"], body["kind"])
        events.append(dict(id=event_id, body=body, refs=refs))
    manifest = work_view.chain_manifest(events, native_digest=native_digest)
    last = bodies[-1]
    seal_id = work_view.chain_seal_id(last["item"], manifest["count"], manifest["digest"])
    seal = {name: last[name] for name in ("item", "title", "rev", "status")}
    seal.update(kind="transition", reason=work_view.CHAIN_SEAL_REASON,
                body=canonical(manifest).decode().rstrip())
    return [*events, dict(id=seal_id, body=seal, refs=[manifest["last"]])]
