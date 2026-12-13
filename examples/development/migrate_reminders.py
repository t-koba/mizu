"""Move legacy doing/blocked deadline waits to independent reminder queues.

Pause the project and stop all writers. Keep them stopped through verification:
lock probes detect contention, not a running installation. Run this before
migrate_history.py on the stopped legacy work-items/ directory. Preview with

    python3 examples/development/migrate_reminders.py --config config.toml \
        --project-root DATA/projects/NAME

Then repeat with --apply. Each holder needs a <holder>_reminders declaration
like worker_reminders in queues.toml. Apply appends the host reminder message
(idempotent queue ids record an intent before the publish) before atomically
clearing only the legacy tail revision's wait. After interruption rerun unchanged:
queue ids are idempotent and the legacy tail still carries the deadline until
it is cleared. Never rewrites the immutable work_history queue; run before
migrate_history.py while work-items/ is still the source.

Wait smoke pins move to the item. If their union exceeds the item limit,
resolve the excess pins in the source installation before retrying; never
remove evidence still in use. Delivery preserves the original UTC offset.
"""
import argparse
import json
import sys
from pathlib import Path

sys.path[:0] = [str(Path(__file__).resolve().parents[2] / "src"), str(Path(__file__).resolve().parent)]

from mizu.config import load  # noqa: E402
from mizu.errors import Denied, MizuError  # noqa: E402
from mizu.fs import PREVIEW_BYTES, canonical, digest, lock, safe_read, write_json  # noqa: E402
from mizu.kernel.queues import QueueField, _instant  # noqa: E402
from mizu.queue_facts import waking  # noqa: E402
from mizu.project import Project  # noqa: E402
from mizu.smoke_refs import validate_refs  # noqa: E402
from mizu.work_items import _directory  # noqa: E402
from migrate_history import NAMES, Legacy, active_deadline  # noqa: E402
from migrate_scope import Preview  # noqa: E402


def reminder(project, item):
    key, rev, holder, wait = item["id"], item["rev"], item["holder"], item["wait"]
    if (not isinstance(wait, dict) or wait.get("kind") != "deadline"
            or set(wait) - {"kind", "at", "smoke_refs"} or "at" not in wait):
        raise Denied(f"Invalid deadline on {key}")
    at = wait.get("at")
    if _instant(at, "deadline").isoformat(timespec="seconds") != at:
        raise Denied(f"Invalid deadline on {key}")
    wait_refs = list(validate_refs(wait["smoke_refs"])) if "smoke_refs" in wait else []
    name, owner = f"{holder}_reminders", f"role:{holder}"
    config = project.config
    queue = config.queues.get(name)
    if (holder not in project.roles or not queue or not queue.independent_delivery
            or owner not in queue.read or owner not in queue.wake or "host" not in queue.write
            or queue.fields != {"text": QueueField("text", "string", required=True, max=2048)}):
        raise Denied(f"Missing or invalid reminder queue for {key}: {name}")
    if "queues" not in config.roles[holder].capabilities or name not in waking(config, holder):
        raise Denied(f"Cannot wake {holder} via {name}; enable the queues grant and prompt section")
    seed = json.dumps(["reminder-v1", key, rev, at], separators=(",", ":"))
    text = (f"Reminder for {key} rev {rev} holder {holder}: "
            f"deadline {at} elapsed; original deadline wait cleared by offline migration.")
    return {"item": key, "rev": rev, "id": digest(seed.encode())[:32],
            "queue": name, "at": at, "text": text, "smoke_refs": wait_refs}


def _current(items, source, item_id):
    return Preview(items, source)._get(item_id)


def migrate(project, apply, limit):
    root, items = project.root, project.work_items
    control = json.loads(safe_read(root, "control.json", PREVIEW_BYTES))
    if not isinstance(control, dict) or control.get("paused") is not True:
        raise Denied("Pause the project and stop the installation first")
    for name in ("records.lock", "queues.lock"):
        path = root / "locks" / name
        if path.exists():
            with lock(path, blocking=False, create=False):
                pass
    items.require_native_writer()
    active, archive = root / "work-items", root / "work-items.archive"
    pending, archived = _directory(active), _directory(archive)
    if pending == archived:
        raise Denied("Expected exactly one legacy source or archive")
    if not pending:
        raise Denied("Run migrate_reminders on work-items/ before migrate_history.py")
    source = Legacy(active, limit)
    plans = []
    raws = {}
    for item_id in sorted(source.slots):
        item = _current(items, source, item_id)
        if not active_deadline(item):
            continue
        plan = reminder(project, item)
        raws[item_id] = source.read(item_id, item["rev"])
        pins = dict.fromkeys([*item.get("smoke_refs", []), *plan["smoke_refs"]])
        plan["merged_refs"] = validate_refs(list(pins))
        plans.append((item, plan))
    # Check every union before the first append. Preserve item order.
    if not apply:
        return {"planned": [plan for _, plan in plans]}
    store = project.kernel_queues
    for item, plan in plans:
        key, rev = item["id"], item["rev"]
        body = {"text": plan["text"]}
        store.append(plan["queue"], body, "host", deliver_at=plan["at"], id=plan["id"])
        message = store._message_by_id(plan["id"])
        expected = {"queue": plan["queue"], "author": "host", "id": plan["id"],
                    "deliver_at": plan["at"], "body": body, "refs": []}
        if not message or message.get("replaces") or not expected.items() <= message.items():
            raise Denied(f"Reminder not stored exactly for {key}")
        tail = active / key / NAMES[rev]
        with lock(root / "locks/records.lock", blocking=False):
            raw = source.read(key, rev)
            if canonical(raw) != canonical(raws[key]):
                raise Denied(f"Tail changed for {key}")
            updated = dict(item, wait=None)
            if plan["merged_refs"]:
                updated["smoke_refs"] = plan["merged_refs"]
            write_json(tail, updated)
        if source.read(key, rev) != updated:
            raise Denied(f"Incorrect migrated item: {key}")
    return {"migrated": len(plans), "verified": True}


def main(argv=None):
    parser = argparse.ArgumentParser(allow_abbrev=False, description=__doc__.splitlines()[0])
    parser.add_argument("--project-root", required=True, type=Path)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--max-records", type=int, default=100000)
    args = parser.parse_args(argv)
    try:
        root = args.project_root
        if root.is_symlink() or args.config.is_symlink() or not args.config.is_file():
            raise Denied("Use a real project directory and configuration file")
        project = Project(load(args.config), root.name, read_only=True)
        if project.root.resolve(strict=True) != root.resolve(strict=True):
            raise Denied("Project root does not match configuration")
        print(json.dumps({"project": project.name, **migrate(project, args.apply, args.max_records)}))
        return 0
    except (MizuError, OSError, ValueError, RecursionError) as exc:
        print(f"migrate_reminders: {str(exc)[:600]}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
