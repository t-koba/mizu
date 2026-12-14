"""Shared archival fixtures for Stage-3 work resolution tests."""
import json

import convert_work
import work_view
from mizu.fs import canonical


def append_archival_waiter(store, item, wait, *, holder, sealed=True):
    """Append one host-authored, blocked waiter chain, optionally stopping before its seal."""
    bodies = [
        {"kind": "item", "item": item, "rev": 1, "status": "open", "title": "Example"},
        {"kind": "transition", "item": item, "rev": 2, "status": "blocked",
         "title": "Example", "holder": holder, "reason": "Wait"},
        {"kind": "wait", "item": item, "rev": 2, "status": "blocked",
         "title": "Example", "body": json.dumps(wait)},
    ]
    events = []
    for body in bodies:
        refs = [] if not events else [events[-1]["id"]]
        event_id = convert_work.chain_message_id(item, body["rev"], body["kind"])
        store.append("work", body, "host", refs=refs, id=event_id)
        events.append({"id": event_id, "body": body, "refs": refs})

    if not sealed:
        return events[-1]["id"]
    manifest = work_view.chain_manifest(events)
    seal_id = work_view.chain_seal_id(item, manifest["count"], manifest["digest"])
    seal = {"kind": "transition", "item": item, "rev": 2, "title": "Example",
            "status": "blocked", "reason": work_view.CHAIN_SEAL_REASON,
            "body": canonical(manifest).decode("utf-8").rstrip("\n")}
    store.append("work", seal, "host", refs=[events[-1]["id"]], id=seal_id)
    return events[-1]["id"]
