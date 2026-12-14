"""Per-scan projections for ready work and blocked diagnostics."""
from __future__ import annotations

from mizu.fs import canonical, digest

from . import waits


class ReadySelection:
    def __init__(self, store, *, role_name=None, writer_roles=None, ci_unreachable=None):
        self.store = store
        self.role = role_name
        self.writer_roles = writer_roles
        self.ci_unreachable = ci_unreachable
        self.snapshot = waits.current_snapshot_once(store)
        self.unknown_blocked = self.held_pending_waits = self.ready_sum = 0

    def project(self, item, view):
        if not waits.visible_to_role(item, self.role):
            return None
        blocked = item["status"] == "blocked"
        wait = item.get("wait")
        state = None
        if blocked or wait is not None:
            if not blocked and (self.role is None or item["status"] != "doing"):
                return None
            state = waits.liveness(self.store, wait, self.snapshot, item=item,
                                   writer_roles=self.writer_roles, ci_unreachable=self.ci_unreachable)
            kind = state["state"]
            if blocked:
                if kind == "unknown":
                    self.unknown_blocked += 1
                if kind not in ("due", "impossible", "absent", "terminal") and not (
                        kind == "pending" and state.get("self_resolvable")):
                    return None
            elif kind in ("pending", "unknown", "receipt_bound"):
                self.held_pending_waits += 1
                return None

        leaf = b"ready-item-v1\0" + item["id"].encode()
        if blocked and state["state"] == "terminal":
            leaf += canonical(state["evidence"])
        if "wait_resolution" in item:
            leaf += b"\0wait-resolution-v1\0" + canonical(item["wait_resolution"])
        self.ready_sum = (self.ready_sum + int(digest(leaf), 16)) % (1 << 256)
        return self.store._open_row(item, view, wait_liveness=state)

    def finish(self, result):
        signature = digest(canonical(["ready-set-v1", result["total"], f"{self.ready_sum:064x}"]))
        return {**result, "signature": signature, "unknown_blocked": self.unknown_blocked,
                "held_pending_waits": self.held_pending_waits,
                "coverage_complete": self.unknown_blocked == 0}


class BlockedSelection:
    def __init__(self, store, *, writer_roles=None, include_open_count=False):
        self.store = store
        self.writer_roles = writer_roles
        self.include_open_count = include_open_count
        self.open_count = 0
        self.snapshot = waits.current_snapshot_once(store)
        self.counts = {state: 0 for state in ("absent", "pending", "due", "impossible",
                                              "receipt_bound", "terminal", "unknown")}

    def project(self, item, view):
        self.open_count += 1
        if item["status"] != "blocked":
            return None
        state = waits.liveness(self.store, item.get("wait"), self.snapshot, item=item,
                               writer_roles=self.writer_roles)
        self.counts[state["state"]] += 1
        key, row = self.store._open_row(item, view)
        pending = state["state"] in ("pending", "receipt_bound")
        return (pending, *key), {"id": row["id"], "rev": row["rev"], "holder": row["holder"], **state}

    def finish(self, result):
        complete = self.counts["unknown"] == 0
        diagnostic = {key: result[key] for key in ("items", "overflow_count", "truncated")}
        if self.include_open_count:
            diagnostic["open_count"] = self.open_count
        return {**diagnostic, "total": result["total"] if complete else None,
                "counts": self.counts if complete else None, "coverage_complete": complete,
                "diagnostic": None if complete else "incomplete"}
