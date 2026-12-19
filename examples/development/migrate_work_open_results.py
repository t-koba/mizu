"""Offline, operator-only conversion of retained open results. Stop writers first."""
import argparse
import json

from mizu_development import work_records
from mizu_development import work_open_requests as requests
from mizu_development.work_open_requests import RESULTS, WORKER
from mizu_development.work_records import ConversionError, canonical
from mizu_development import work_action
from mizu_development import work_view
from submit_work_open_request import open_queues
from mizu.errors import MizuError
from mizu.fs import atomic_write, digest, lock, safe_read
from mizu.snapshot import open_store

BATCH = 64


def v1_id(key):
    return digest(canonical(["work-open-result-v1", key]))[:32]


def _source(store, seq):
    with store._locked():
        removed = store._removed(RESULTS, seq)
        pruned = store._pruned(RESULTS, seq)
        if removed or pruned:
            if (removed and (removed["by"] != "operator" or pruned)
                    or store._message(RESULTS, seq) is not None):
                raise ConversionError("ambiguous open result gap")
            return None
        if seq <= store._retained(RESULTS) and store._message(RESULTS, seq) is None:
            return None
        row = store._retained_row(RESULTS, seq)
    live = store.message(row["id"], "operator")
    if (row["author"] != WORKER or "replaces" in row or row["deliver_at"] is not None
            or row != {k: v for k, v in live.items() if k != "replaced_by"}):
        raise ConversionError("expected an exact worker source result")
    return live


def _plan(store, old, schema, snapshot_lookup):
    body = old["body"]
    key = requests.check_request_id(body.get("request"))
    target = requests.result_id(key)
    refs = [key]
    if body.get("outcome") == "opened":
        refs.append(requests.transition_id(key))
    if (old["id"] != v1_id(key) or old["refs"] != refs
            or set(body) - {"request", "item", "expected_rev", "outcome", "observed_rev", "transition"}
            or ("item" in body) != ("expected_rev" in body)):
        raise ConversionError("invalid v1 open result")
    request = store.message(key, "operator")
    retired = "removed" in request
    incoming = set(refs[1:]) | {old["id"]}
    if "replaced_by" in old and not retired:
        incoming.add(target)
    with store._locked():
        # Live requests may carry unrelated citations; removed requests need
        # complete reference proof before their refusal is retired.
        request_refs = {entry[0] for entry in store._referrer_entries(key)}
        request_refs_valid = request_refs == incoming if retired else incoming <= request_refs
        if (store._referrer_entries(old["id"]) or not request_refs_valid
                or store._referrer_entries(target)):
            raise ConversionError("unexpected inbound open result or incomplete request references")
        if "replaced_by" not in old and (store._id_pointer(target) is not None
                                          or store._retire_pending(target) or store._replacement_holds(target)):
            raise ConversionError("occupied v2 result id")
    if request["id"] != key:
        raise ConversionError("wrong request")
    if "item" in body:
        requests.check_binding(body["item"], body["expected_rev"])
        if not retired and any(body[k] != request["body"][k] for k in ("item", "expected_rev")):
            raise ConversionError("conflicting v1 binding")
    new = dict(body, version=2, source_id=old["id"], source_digest=digest(canonical(body)))
    plan = dict(id=target, body=new, replaces=old["id"], refs=[] if retired else refs)
    candidate = dict(plan, queue=RESULTS, seq=old["seq"] + 1, author="operator")
    if retired:
        if "item" in body:
            requests.check_binding(body["item"], body["expected_rev"])
            requests.check_refusal(body, body["expected_rev"])
            new["binding_state"] = "bound"
            item = body["item"]
            thread = work_view.project_thread(work_action.catalog_query(store), item, schema,
                                              snapshot_lookup=snapshot_lookup,
                                              message_lookup=work_action.catalog_lookup(store))
            if body["outcome"] == "missing":
                if (thread and work_records.timestamp(thread["events"][0][0]["at"], "seed")
                        < work_records.timestamp(old["at"], "result")):
                    raise ConversionError("missing refusal contradicts existing work")
            requests.plan_request_retirement(request, candidate, thread, [], refs_complete=True)
        else:
            requests.check_refusal(body, None)
            new["binding_state"] = "unavailable"
            # The only incoming link is the source we are retiring.
            requests.plan_request_retirement(request, candidate, None, [], refs_complete=True)
    else:
        binding = requests.check_request(request)
        new.update(binding_state="bound", item=binding["item"], expected_rev=binding["expected_rev"])
        thread = work_view.project_thread(work_action.catalog_query(store), binding["item"], schema,
                                          snapshot_lookup=snapshot_lookup,
                                          message_lookup=work_action.catalog_lookup(store))
        if body.get("outcome") == "missing":
            if (thread and work_records.timestamp(thread["events"][0][0]["at"], "seed")
                    < work_records.timestamp(old["at"], "result")):
                raise ConversionError("missing refusal contradicts existing work")
        elif thread is None:
            raise ConversionError("missing result thread")
        requests.plan_open_request(request, thread, result=candidate)
    return plan


def _verify(store, seq, fingerprint):
    with store._locked():
        row = store._retained_row(RESULTS, seq)
    live = store.message(row["id"], "operator")
    if (live != row or row["author"] != "operator" or row["deliver_at"] is not None
            or digest(canonical({k: row[k] for k in ("id", "body", "replaces", "refs")})) != fingerprint):
        raise ConversionError("v2 replacement does not match migration plan")
    return row


def migrate(store, snapshot_lookup=None, *, limit=BATCH):
    """Run a bounded pass while offline. Return true only after durable completion.

    Both passes walk the frozen source prefix (end). Before each append,
    checkpoint its fingerprint so a retry can verify slot end + written + 1
    even if removal committed and the source body has gone.
    """
    installed = work_records.selected_config().queues
    requests.check_queues(store.queues, installed)
    path = store.root / requests.MIGRATION
    with lock(store.root / "locks" / "work-action.lock"):
        with store._locked():
            head = store._head(RESULTS)
        try:
            path.lstat()
        except FileNotFoundError:
            phase, end, cursor, written, pending = "preflight", head, 0, 0, None
        else:
            raw = safe_read(store.root, requests.MIGRATION, 1024)
            if raw == requests.COMPLETE:
                return True
            state = json.loads(raw)
            phase, end, cursor, written, pending = state["progress"]
            if (raw != _checkpoint(*state["progress"]) or phase not in ("preflight", "apply")
                    or any(type(n) is not int for n in (cursor, end, written))
                    or not 0 <= written <= cursor <= end
                    or phase == "preflight" and (written or pending is not None)
                    or pending is not None and (cursor == end or not work_records.DIGEST.fullmatch(pending))):
                raise ConversionError("invalid open result migration progress")
        if head != end + written and not (pending and head == end + written + 1):
            raise ConversionError("open results changed during migration")
        for _ in range(min(limit, BATCH)):
            if cursor == end:
                if phase == "apply" or not end:
                    break
                phase, cursor = "apply", 0
            old = _source(store, cursor + 1)
            if old is not None:
                plan = _plan(store, old, work_records.declaration(), snapshot_lookup)
                fingerprint = digest(canonical(plan))
                if (pending is not None and pending != fingerprint
                        or "replaced_by" in old and (not pending or old["replaced_by"] != plan["id"])):
                    raise ConversionError("unexpected partial migration")
                if phase == "apply" and "replaced_by" not in old:
                    pending = fingerprint
                    atomic_write(path, _checkpoint(phase, end, cursor, written, pending))
                    store.append(RESULTS, actor="operator", **plan)
            if pending:
                row = _verify(store, end + written + 1, pending)
                if old is not None:
                    store.remove(old["id"], "operator", expected=old)
                tombstone = store.message(row["replaces"], "operator")
                if (tombstone["queue"] != RESULTS or tombstone["seq"] != cursor + 1
                        or tombstone.get("removed", {}).get("by") != "operator"):
                    raise ConversionError("unconfirmed source removal")
                written += 1
                pending = None
            cursor += 1
        with store._locked():
            if store._head(RESULTS) != end + written:
                raise ConversionError("unexpected result queue head")
        complete = cursor == end and (not end or phase == "apply")
        atomic_write(path, requests.COMPLETE if complete else _checkpoint(phase, end, cursor, written, pending))
        return complete


def _checkpoint(*progress):
    return canonical(dict(version=2, progress=progress, digest=digest(canonical(progress))))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("project")
    try:
        store = open_queues(parser.parse_args().project)
        snapshots = open_store(store.root, work_records.selected_config(), create_dirs=False)
        print("complete" if migrate(store, snapshots.binding) else "incomplete: run again")
    except (MizuError, ConversionError, OSError, ValueError, KeyError, TypeError) as exc:
        parser.exit(1, f"migration refused: {work_records.bounded(str(exc))}\n")
