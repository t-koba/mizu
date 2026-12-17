"""Shared preparation-only queue entries for ready-work example tests."""
import hashlib

WORKER = "role:worker"


def entry_for(item, *, status="blocked", holder=WORKER, wait=None, seed="a", ident="b",
              title="Example", created_at="2026-01-01T00:00:00+00:00", rev=2):
    view = {"item": item, "status": status, "rev": rev, "title": title, "holder": holder,
            "created_at": created_at}
    if wait is not None:
        view["wait"] = wait
    seed_event = hashlib.sha256((seed + item).encode()).hexdigest()[:32]
    ident_value = hashlib.sha256((ident + item).encode()).hexdigest()[:32]
    return {"view": view, "item": item, "seed_event": seed_event, "id": ident_value}


def catalog_for(entries):
    return {"item_filter": None, "coverage_incomplete": False, "incomplete": [],
            "active": entries, "stale": []}
