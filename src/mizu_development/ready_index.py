"""Derived ready-set contributions, maintained in the items transaction."""
import json

from mizu.errors import Denied
from mizu.fs import DIGEST, canonical, digest

from . import waits

TABLES = """
CREATE TABLE ready_static(
    bucket TEXT PRIMARY KEY NOT NULL, n INTEGER NOT NULL CHECK(typeof(n)='integer' AND n>0),
    sum TEXT NOT NULL CHECK(length(sum)=64));
CREATE INDEX items_doing_wait ON items(holder) WHERE status='doing' AND wait_kind IS NOT NULL;
"""
MOD = 1 << 256


def leaf(item, state=None):
    data = b"ready-item-v1\0" + item["id"].encode()
    if item["status"] == "blocked" and state["state"] == "terminal":
        data += canonical(state["evidence"])
    if "wait_resolution" in item:
        data += b"\0wait-resolution-v1\0" + canonical(item["wait_resolution"])
    return int(digest(data), 16)


def _static(row):
    if row is None:
        return None
    status, holder, kind, raw = row[2], row[3], row[8], row[-1]
    # waits.stored requires a string kind even for inert legacy waits. Only
    # absent/null waits index as NULL; blocked rows always need liveness.
    if status in ("open", "doing") and kind is None:
        return (status if holder is None else "held:" + holder), leaf(json.loads(raw))


def _numbers(n, value):
    if type(n) is not int or n <= 0 or not isinstance(value, str) or not DIGEST.fullmatch(value):
        raise Denied("Malformed ready aggregate")
    return n, int(value, 16)


def _adjust(current, sign, amount):
    n, total = (0, 0) if current is None else _numbers(*current)
    n += sign
    total = (total + sign * amount) % MOD
    if n < 0 or (not n and total):
        raise Denied("Inconsistent ready aggregate")
    return n, f"{total:064x}"


def replace(db, previous, row):
    old, new = _static(previous), _static(row)
    if old == new:
        return
    for sign, contribution in ((-1, old), (1, new)):
        if contribution is None:
            continue
        bucket, amount = contribution
        key = (bucket,)
        current = db.execute("SELECT n, sum FROM ready_static WHERE bucket=?", key).fetchone()
        n, value = _adjust(current, sign, amount)
        if n:
            db.execute("INSERT OR REPLACE INTO ready_static VALUES (?, ?, ?)", (bucket, n, value))
        else:
            db.execute("DELETE FROM ready_static WHERE bucket=?", key)


def divergence(rows, indexed):
    buckets = {}
    for row in rows:
        if contribution := _static(row):
            bucket, amount = contribution
            buckets[bucket] = _adjust(buckets.get(bucket), 1, amount)
    return sorted("ready-static:" + key for key in buckets.keys() | indexed.keys()
                  if buckets.get(key) != indexed.get(key))


def static(db, role):
    sql = "SELECT n, sum FROM ready_static"
    rows = (db.execute(sql) if role is None else
            db.execute(sql + " WHERE bucket IN ('open', ?)", ("held:" + role,)))
    for row in rows:
        yield _numbers(*row)


def dynamic(db, role, kinds=()):
    """Disjoint seeks: OR on holder scans foreign waits; ordering needs a sort."""
    query = "SELECT item, doing_since, blocked_since FROM items INDEXED BY "
    blocked = query + "items_open WHERE status='blocked'"
    doing = query + "items_doing_wait WHERE status='doing' AND wait_kind IS NOT NULL"
    if kinds:
        ci = query + "items_ci_wait WHERE wait_kind IN (" + ",".join("?" * len(kinds)) + ")"
        blocked, doing = ci + " AND status='blocked'", ci + " AND status='doing'"
    if role is None:
        return db.execute(blocked, kinds)
    return db.execute(blocked + " AND holder IS NULL UNION ALL " + blocked +
                      " AND holder=? UNION ALL " + doing + " AND holder=?",
                      (*kinds, *kinds, role, *kinds, role))


def ci_candidates(db, role, decode, kinds):
    """Keep only adapter inputs: no ledger read may span the adapter call."""
    candidates = []
    for row in dynamic(db, role, tuple(kinds)):
        item, _ = decode(*row)
        if (waits.visible_to_role(item, role) and item["status"] in ("blocked", "doing")
                and (item.get("wait") or {}).get("kind") in kinds):
            candidates.append({k: item[k] for k in ("id", "rev", "wait")})
    return candidates


def snapshot(db):
    return {key: (n, value) for key, n, value in db.execute("SELECT bucket, n, sum FROM ready_static")}
