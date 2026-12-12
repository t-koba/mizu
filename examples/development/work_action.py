"""Pre-cutover worker action; stdin is the trusted host's driver_call envelope."""
import json
from pathlib import Path
import sys
import tomllib

if __name__ == "__main__":
    if not (sys.flags.isolated and sys.flags.no_site and len(sys.argv) == 1):
        sys.exit("Use the installed isolated action command")
    HERE = Path(__file__).resolve().parent
    sys.dont_write_bytecode = True
    sys.path.extend((str(HERE.parents[1] / "src"), str(HERE)))

from mizu.config import load
from mizu.fs import identifier, lock
from mizu.kernel.drivers import _loads, validate_request
from mizu.kernel.queue_query import query_queue
from mizu.kernel.queues import QueueStore, parse_queues
from mizu.snapshot import open_store
import convert_work
import work_view
import work_writer


def live_reader(store, schema, actor, *, seed_retry=None):
    """Restrict every indexed replay (including dependency hops) to live events."""
    # Exact indexed pages arrive newest first, one complete thread at a time.
    newer = None

    def query(args):
        nonlocal newer
        scope = args["query"]["scope"]
        if args["queue"] != work_view.QUEUE or scope["field"] != "body.item":
            raise ValueError
        item = scope["value"]
        page = query_queue(store, actor="role:" + actor, **args)
        if "cursor" not in args:
            newer = None
        for row in page["rows"]:
            body = row["message"]["body"]
            rev = body["rev"]
            kind = "item" if rev == 1 else "transition"
            status = body["status"]
            if (body["kind"] != kind or (newer and newer["rev"] != rev + 1)
                    or (newer and newer["status"] == "blocked" and status != "doing")
                    or row["id"] != work_writer._message_id(item, rev, kind)
                    or (rev == 1 and work_view.delivery_value(body) is not None)):
                raise ValueError
            if status == "blocked":
                wait = work_view.parsed_wait(body.get("wait"), schema)
                if (rev == 1 or wait.get("kind") not in ("deadline", "code_change", "object_resolved")
                        or work_writer._normalized_wait(wait) != wait):
                    raise ValueError
                work_writer._refuse_self_object_wait(item, wait)
            else:
                closed_retry = newer is None and item == seed_retry and status == "dropped"
                if "wait" in body or (status not in ("open", "doing") and not closed_retry):
                    raise ValueError
            newer = body
        return page

    return query


def apply(store, schema, actor, request, *, snapshots=None):
    action = request["action"]
    if action == "create":
        if set(request) - {"action", "title", "idempotency_key", "description", "origin", "scope"}:
            raise ValueError
        key = convert_work.text_field(request["idempotency_key"], "key", limit=128)
        title = convert_work.text_field(request["title"], "title", limit=convert_work.MAX_TITLE)
        item = work_writer._item_id(actor, key)
    else:
        fields = {"action", "item", "expected_rev", "reason"}
        if action in ("doing", "open"):
            fields.add("scope")
        elif action == "bind":
            fields.add("snapshot_id")
        elif action == "blocked":
            choices = {"deadline", "target_item", "code_change"}
            fields.update(choices)
            if len(choices.intersection(request)) != 1:
                raise ValueError
        elif action != "dropped":
            raise ValueError
        if (set(request) - fields
                or not convert_work.ITEM_ID.fullmatch(request["item"])):
            raise ValueError
        item = request["item"]

    # Replay checks exact manifests, not the mutable publication window.
    lookup = snapshots.binding if snapshots is not None else None
    query = live_reader(store, schema, actor, seed_retry=item if action == "create" else None)
    thread = work_view.project_thread(query, item, schema, snapshot_lookup=lookup)
    if action == "create":
        result = work_writer.append_seed(
            store, schema, actor=actor, idempotency_key=key, title=title,
            description=request.get("description"), origin=request.get("origin"), scope=request.get("scope"))
    else:
        if not thread:
            raise ValueError
        current = thread["item"]
        if type(request["expected_rev"]) is not int or current["rev"] != request["expected_rev"]:
            raise ValueError
        tail = dict(actor=actor, previous=current, previous_event_id=thread["events"][-1][0]["id"],
                    expected_rev=current["rev"], reason=request.get("reason"))
        if action == "bind":
            snapshot_id = request["snapshot_id"]
            if (snapshots is None or not work_view.is_digest(snapshot_id)
                    or snapshot_id not in snapshots._history_ids()):
                raise ValueError
            record = snapshots.get(snapshot_id)
            snapshot = {key: record[key] for key in ("id", "code_digest")}
            result = work_writer.append_binding(store, schema, **tail, snapshot=snapshot,
                                                snapshot_lookup=lookup)
        elif action == "blocked":
            if "target_item" in request:
                wait = {"kind": "object_resolved",
                        "subject": {"type": "work_item", "id": request["target_item"]}}
                policy = Path(__file__).with_name("work_policy.toml")
                limits = tomllib.loads(policy.read_text(encoding="utf-8"))
                tail.update(object_wait_query=query, object_wait_snapshot_lookup=lookup,
                            object_wait_chain_limit=limits["object_wait_chain_limit"])
            elif "code_change" in request:
                if request["code_change"] is not True or snapshots is None:
                    raise ValueError
                wait = {"kind": "code_change", "digest": snapshots.get()["code_digest"]}
            else:
                wait = {"kind": "deadline", "at": request["deadline"]}
            result = work_writer.append_blocked(store, schema, **tail, wait=wait)
        elif action == "dropped":
            if current["status"] == "blocked":
                raise ValueError
            result = work_writer.append_drop(store, schema, **tail)
        else:
            result = work_writer.append_transition(store, schema, **tail, status=action,
                                                   scope=request.get("scope"))
    message = result["message"]
    return {"item": item, "rev": message["body"]["rev"], "status": message["body"]["status"],
            "event": message["id"]}


def main(envelope):
    context = envelope["context"]
    if (set(envelope) != {"context", "request"}
            or set(context) != {"project_root", "config_file", "project", "role", "run_id"}
            or context["role"] != "worker" or not Path(context["config_file"]).is_absolute()):
        raise ValueError
    identifier(context["run_id"])
    config = load(Path(context["config_file"]))
    root = config.data / "projects" / identifier(context["project"])
    driver = config.drivers["work_action"]
    policy = config.queues["work"]
    installed = tomllib.loads(convert_work.SCHEMA_FILE.read_text(encoding="utf-8"))["queues"]
    if (root != Path(context["project_root"]) or root.resolve(strict=True) != root
            or not (root / "project.toml").is_file()
            or driver.tool.roles != ("worker",)
            or "driver_tools" not in config.roles["worker"].capabilities
            or policy.generic_write is not False or "item" not in policy.query_indexes
            or (envelope["request"].get("action") == "bind"
                and not {"snapshot", "delivery.snapshot_id"}.issubset(policy.snapshot_refs))
            or policy.fields != parse_queues(installed)["work"].fields):
        raise ValueError
    validate_request(driver, envelope["request"])
    locks = root / "locks"
    with lock(locks / "work-action.lock"), lock(locks / "publication.lock"):
        return apply(QueueStore(root, config.queues), installed["work"]["schema"],
                     context["role"], envelope["request"], snapshots=open_store(root, config, create_dirs=False))


if __name__ == "__main__":
    try:
        print(json.dumps(main(_loads(sys.stdin.buffer.read().decode("utf-8")))))
    except Exception:
        sys.exit("Work action failed; inspect the exact queue thread before retrying")
