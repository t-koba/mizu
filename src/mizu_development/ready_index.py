"""Derived ready-set contributions, maintained in the items transaction."""
import json

from mizu.errors import Denied
from mizu.fs import DIGEST, canonical, digest

from . import published_waits, waits

_OTHER = " AND ".join(f"wait_kind IS NOT '{kind}'" for kind in published_waits.TABLE)
_BLOCKED = f"status='blocked' AND {_OTHER}"
_DOING = f"status='doing' AND wait_kind IS NOT NULL AND {_OTHER}"
TABLES = f"""
CREATE TABLE ready_static(
    bucket TEXT PRIMARY KEY NOT NULL, n INTEGER NOT NULL CHECK(typeof(n)='integer' AND n>0),
    sum TEXT NOT NULL CHECK(length(sum)=64));
CREATE INDEX items_blocked_remaining ON items(holder) WHERE {_BLOCKED};
CREATE INDEX items_doing_remaining ON items(holder) WHERE {_DOING};
"""
MOD = 1 << 256


def leaf(item, state=None):
    data = b"ready-item-v1\0" + item["id"].encode()
    if state and item["status"] == "blocked" and state["state"] == "terminal":
        data += canonical(state["evidence"])
    if "wait_resolution" in item:
        data += b"\0wait-resolution-v1\0" + canonical(item["wait_resolution"])
    return int(digest(data), 16)


def _buckets(row):
    if row is None:
        return
    status, holder, kind, raw = row[2], row[3], row[8], row[-1]
    if status in ("open", "doing") and kind is None:
        yield (status if holder is None else "held:" + holder), leaf(json.loads(raw))
    elif status in ("blocked", "doing") and kind in published_waits.TABLE:
        item = json.loads(raw)
        amount = leaf(item)
        try:
            wait = waits.stored(None, item["wait"])
        except Denied:
            yield f"pub:{status}:invalid:{holder or ''}", amount
            return
        key = f"pub:{status}:{kind}:{holder or ''}"
        yield key, amount
        yield f"match:{key}:{wait[published_waits.TABLE[kind].baseline]}", amount


def _numbers(n, value):
    if type(n) is not int or n <= 0 or not isinstance(value, str) or not DIGEST.fullmatch(value):
        raise Denied("Malformed ready aggregate")
    return n, int(value, 16)


def _adjust(current, delta, amount):
    n, total = (0, 0) if current is None else _numbers(*current)
    n += delta
    total = (total + amount) % MOD
    if n < 0 or (not n and total):
        raise Denied("Inconsistent ready aggregate")
    return n, f"{total:064x}"


def replace(db, previous, row):
    old, new = set(_buckets(previous)), set(_buckets(row))
    for bucket, amount in old ^ new:
        sign = -1 if (bucket, amount) in old else 1
        key = (bucket,)
        current = db.execute("SELECT n, sum FROM ready_static WHERE bucket=?", key).fetchone()
        n, value = _adjust(current, sign, sign * amount)
        if n:
            db.execute("INSERT OR REPLACE INTO ready_static VALUES (?, ?, ?)", (bucket, n, value))
        else:
            db.execute("DELETE FROM ready_static WHERE bucket=?", key)


def divergence(rows, indexed):
    buckets = {}
    for row in rows:
        for bucket, amount in _buckets(row):
            buckets[bucket] = _adjust(buckets.get(bucket), 1, amount)
    return sorted("ready-static:" + key for key in buckets.keys() | indexed.keys()
                  if buckets.get(key) != indexed.get(key))


def static(db, role):
    if role is None:
        rows = db.execute("SELECT n, sum FROM ready_static WHERE bucket='open' OR bucket='doing' "
                          "OR bucket GLOB 'held:*'")
    else:
        rows = db.execute("SELECT n, sum FROM ready_static WHERE bucket IN ('open', ?)",
                          ("held:" + role,))
    for row in rows:
        yield _numbers(*row)


def published(db, role, snapshot):
    """Split visible totals at the head, never enumerate historical baselines."""
    query = "SELECT bucket, n, sum FROM ready_static WHERE bucket "
    if role is None:
        totals = db.execute(query + "GLOB 'pub:blocked:*'")
    else:
        keys = [f"pub:{status}:{kind}:{holder}" for kind in (*published_waits.TABLE, "invalid")
                for status, holder in (("blocked", ""), ("blocked", role), ("doing", role))]
        totals = db.execute(query + "IN (" + ",".join("?" * len(keys)) + ")", keys)
    for key, n, value in totals:
        _, status, kind, holder = key.split(":", 3)
        n, amount = _numbers(n, value)
        if kind != "invalid":
            spec = published_waits.TABLE[kind]
            try:
                baseline = published_waits.snapshot_field(snapshot(), spec.field)
            except ValueError:
                baseline = None
            if baseline is not None:
                row = db.execute(query + "=?", (f"match:{key}:{baseline}",)).fetchone()
                if row:
                    count, part = _numbers(*row[1:])
                    yield status, holder or None, kind, baseline, count, part
                    n, amount = _adjust((n, value), -count, -part)
                    amount = int(amount, 16)
        if n:
            yield status, holder or None, kind, None, n, amount


def dynamic(db, role, kinds=(), *, limit=None):
    """Remaining waits only: published kinds fold in ready_static, never scanned here."""
    query = "SELECT item, doing_since, blocked_since FROM items INDEXED BY "
    if kinds:
        ci = query + "items_ci_wait WHERE wait_kind IN (" + ",".join("?" * len(kinds)) + ")"
        blocked, doing = ci + " AND status='blocked'", ci + " AND status='doing'"
    else:
        blocked = query + "items_blocked_remaining WHERE " + _BLOCKED
        doing = query + "items_doing_remaining WHERE " + _DOING
    if role is None:
        sql, params = blocked, tuple(kinds)
    else:
        sql = (blocked + " AND holder IS NULL UNION ALL " + blocked +
               " AND holder=? UNION ALL " + doing + " AND holder=?")
        params = (*kinds, *kinds, role, *kinds, role)
    if limit is not None:
        sql += " LIMIT ?"
        params += (limit,)
    return db.execute(sql, params)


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
