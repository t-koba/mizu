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
import convert_work
import work_view
import work_writer


def live_thread(store, schema, actor, item, *, creating):
    def query(args):
        if args["query"]["scope"] != {"field": "body.item", "value": item}:
            raise ValueError
        return query_queue(store, actor="role:" + actor, **args)

    thread = work_view.project_thread(query, item, schema)
    if thread:
        current = thread["item"]
        if (thread["seal_event"]
                or current.get("wait") or current["rev"] != len(thread["events"])):
            raise ValueError
        for row, body in thread["events"]:
            closed_seed_retry = (creating and body["rev"] == current["rev"]
                                 and body["status"] == "dropped")
            if (body["kind"] not in ("item", "transition")
                    or (body["status"] not in ("open", "doing") and not closed_seed_retry)
                    or body.get("wait") or work_view.delivery_value(body) is not None
                    or row["id"] != work_writer._message_id(item, body["rev"], body["kind"])):
                raise ValueError
    return thread


def apply(store, schema, actor, request):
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
        elif action != "dropped":
            raise ValueError
        if (set(request) - fields
                or not convert_work.ITEM_ID.fullmatch(request["item"])):
            raise ValueError
        item = request["item"]

    thread = live_thread(store, schema, actor, item, creating=action == "create")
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
        if action == "dropped":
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
            or policy.fields != parse_queues(installed)["work"].fields):
        raise ValueError
    validate_request(driver, envelope["request"])
    with lock(root / "locks" / "work-action.lock"):
        return apply(QueueStore(root, config.queues), installed["work"]["schema"],
                     context["role"], envelope["request"])


if __name__ == "__main__":
    try:
        print(json.dumps(main(_loads(sys.stdin.buffer.read().decode("utf-8")))))
    except Exception:
        sys.exit("Work action failed; inspect the exact queue thread before retrying")
