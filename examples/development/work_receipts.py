"""Backfill terminal or wait-resolution notices on a stopped project, or report live queue receipts.

Pause and stop all writers, back up the project, configure the destination
queues (see work_notices.toml), then preview with --config CONFIG --project-root
DATA/projects/NAME. Repeat with --apply and keep stopped until verified. Retry
interrupted applies unchanged. A temporary work-receipt-append.json binds
the exact queue operation eligible for recovery before history replay. Only matching current heads inherit receipts;
work-item-receipts becomes work-item-receipts.backup for audit, never input
again. Repeat the backfill when adding queues; new lanes start unacknowledged.

--resolutions leaves terminal receipts alone. It migrates held open resolution
heads using the current published snapshot's exact delivery tokens and any
still-valid covered prefix. Under reopen, configure a waking resolution queue
for each assigned work-order writer before migrating. Only this project's
assigned writers and retained holders are checked, so one shared daemon
configuration may declare disjoint queues for other projects.

--report needs no pause. It checks native identities only, never consumes or
repairs, and refuses pending recovery. Counts are per role and routed queue
(lanes), with up to ten identities per state. Missing means not backfilled;
unknown_routing counts imported heads for subscribed statuses even if excluded
by creator filters. --report --item ID restricts replay to one chain and gives
exact current acknowledgements per role/queue. Retry on lock contention.
"""
import argparse
import json
import sys
from contextlib import ExitStack
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from mizu import queue_facts, work_item_resolution, work_item_retirement, work_notices as notices  # noqa: E402
from mizu.config import load  # noqa: E402
from mizu.errors import Denied, MizuError  # noqa: E402
from mizu.fs import (PREVIEW_BYTES, canonical, digest, identifier, lock, rename_exclusive,  # noqa: E402
                     reuse_owned_locks, safe_read, sync_dir, write_json)
from mizu.kernel.queues import MAX_MESSAGE_BYTES, QueueStore  # noqa: E402
from mizu.message_acks import Source  # noqa: E402
from mizu.project import Project  # noqa: E402
from mizu.work_items import _directory, _present, _timestamp  # noqa: E402


def _unique(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise Denied("Duplicate JSON key")
    return result


def _receipts(directory):
    by_event = {}
    for folder in directory.iterdir():
        role = identifier(folder.name)
        if not _directory(folder):
            raise Denied("Missing receipt directory")
        for path in folder.iterdir():
            raw = safe_read(directory.parent, path.relative_to(directory.parent).as_posix(), 1024)
            row = json.loads(raw, object_pairs_hook=_unique)
            key, _, rev = path.stem.partition(".")
            event = f"{notices.SOURCE}:{key}:{rev}"
            if (path.suffix != ".json" or not isinstance(row, dict)
                    or set(row) != {"role", "source", "event", "acknowledged_at"}
                    or row["role"] != role or row["source"] != notices.SOURCE
                    or row["event"] != event or not _timestamp(row["acknowledged_at"])):
                raise Denied("Invalid work-item event receipt")
            by_event.setdefault(event, set()).add(role)
    return by_event


def _heads(items, receipts, selected, resolutions):
    if selected is None:
        histories = items._iter_items(recover=False)
    else:
        histories = [(selected, None, items._history_revisions_locked(selected, recover=False))]
    for key, _, revisions in histories:
        retirement = {}
        roles = ()
        for head in items._iter_chain(key, history_revisions=revisions, retirement=retirement):
            if not resolutions and head["status"] in notices.TERMINALS:
                roles = receipts.pop(f"{notices.SOURCE}:{key}:{head['rev']}", ())
        head = work_item_retirement.project(head, retirement["record"])
        if resolutions:
            if notices._has_resolution(head) and head["holder"] is not None:
                yield head, ()
        elif head["status"] in notices.TERMINALS:
            if retirement["record"] is not None:
                roles = receipts.pop(f"{notices.SOURCE}:{key}:{head['rev']}", ())
            yield head, roles
    if receipts:
        raise Denied("Receipt does not identify a terminal revision")


def _exists(queues, queue, mid, body, refs):
    # Native retry checks the exact host request and any journal binding.
    found = queues._retry_append(dict(queue=queue, id=mid, body=body, refs=refs, author="host"))
    if found is None:
        return False
    if "body" not in found or "replaced_by" in found or "replaces" in found:
        raise Denied("Work notice or acknowledgement is no longer live")
    return True


def _scan(items, queues, routes, heads, selected, apply, marker, *, project=None):
    # History refuses pending queue mutations. Only recover an append that
    # this stopped migration already preflighted, never an unrelated intent.
    intent = queues._retention_json("queues/intent.json", "Invalid queue intent", MAX_MESSAGE_BYTES)
    pending = None
    if intent is not None:
        pending = intent.get("message")
        if (not apply or intent.get("kind", "append") != "append" or intent.get("id_generated") is not False
                or not isinstance(pending, dict) or not {"queue", "id"} <= pending.keys()
                or pending["queue"] not in (*routes, *(decl.ack_queue for decl in routes.values()))
                or not _present(marker)
                or safe_read(items.root, marker.name, PREVIEW_BYTES) != canonical(queues._fingerprint(pending))):
            raise Denied("Queue mutation awaits recovery")
        queues._recover()

    plan = dict(messages=0, acknowledgements=0)
    messages, acks = [], []
    roles = {actor.removeprefix("role:"): dict(pending=0, acknowledged=0, missing=0, unknown_routing=0,
                                               pending_ids=[], acknowledged_ids=[], missing_ids=[])
             for decl in routes.values() for actor in decl.wake}
    result = {"roles": roles}
    if selected:
        result.update(item=selected, acknowledgements={})
    checked = set()
    for head, received in heads:
        if notices._has_resolution(head):
            routed = notices._resolution_messages(queues, routes, head)
            if not routed:
                raise Denied(f"Configure a work-resolution queue for holder {head['holder']!r}")
            if project is not None and head["holder"] not in checked:
                require_wake(project, next(iter(routed)), head["holder"])
                checked.add(head["holder"])
        else:
            creator = notices._creator(items, head)
            if creator is None:
                for actor in {actor for decl in routes.values() for actor in decl.wake
                              if head["status"] in decl.fields["work_terminal"].values}:
                    roles[actor.removeprefix("role:")]["unknown_routing"] += 1
            routed = notices._messages(items, queues, routes, head, creator)
        for name, (mid, body) in routed.items():
            present = _exists(queues, name, mid, body, [])
            if pending and pending["id"] == mid and present:
                plan["messages"] += 1
                pending = None
            if not present:
                plan["messages"] += 1
                if apply:
                    messages.append((name, mid, body))
            decl = routes[name]
            source = Source.bind(dict(queue=name, id=mid, body=body, refs=[]), decl.ack_queue)
            for actor in decl.wake:
                role = actor.removeprefix("role:")
                token = source.token(role)
                receipt = source.body(actor, token)
                queues._body(queues._decl(decl.ack_queue), receipt)
                ack = _exists(queues, decl.ack_queue, token[:32], receipt, [mid])
                if pending and pending["id"] == token[:32] and ack and role in received:
                    plan["acknowledgements"] += 1
                    pending = None
                if ack and not present:
                    raise Denied("Acknowledgement without a live work notice")
                if not ack and role in received:
                    plan["acknowledgements"] += 1
                    if apply:
                        acks.append((source, role, token))
                state = "acknowledged" if ack else "pending" if present else "missing"
                totals = roles[role]
                totals[state] += 1
                sample = totals[state + "_ids"]
                if len(sample) < 10:
                    sample.append(dict(queue=name, id=mid, item=head["id"], rev=head["rev"]))
                if selected:
                    result["acknowledgements"].setdefault(role, {})[name] = ack if present else None
    if pending is not None:
        raise Denied("Unrelated queue mutation awaits recovery")
    return result, plan, messages, acks


def require_wake(project, name, recipient):
    """A declared wake must reach an assigned role through its opening."""
    role = project.config.roles.get(recipient)
    if (recipient not in project.roles or role is None or "queues" not in role.capabilities
            or "queue" not in role.event_wakes or name not in queue_facts.waking(project.config, recipient)):
        raise Denied(f"Cannot wake {recipient} via {name}; check project assignment, queues grant, "
                     "queues prompt section and queue wake")


def _resolution_routes(project):
    routes = notices.resolution_queues(project.work_items)
    if project.settings.get("work_item_wait_resolution", "reopen") == "manual":
        return routes
    by_holder = {decl.fields["holder"].values[0]: name for name, decl in routes.items()}
    for name in project.roles:
        role = project.config.roles[name]
        if role.workspace != "write" or not {"work_order", "work_items_transition"} <= set(role.capabilities):
            continue
        if name not in by_holder:
            raise Denied(f"Configure a work-resolution queue for assigned writer {name!r}")
        if (not work_item_resolution.authorized(role)
                or by_holder[name] not in queue_facts.waking(project.config, name)):
            raise Denied(f"Enable queues capability, queues prompt and queue wake for assigned writer {name!r}")
    return routes


def _delivery(heads, progress):
    # Schema 4 exact receipts survive set changes. Only the compact overflow
    # prefix requires the entire current holder set and a still-live boundary.
    role = progress.get("role")
    exact = set(progress.get("wait_resolution_tokens", ()))
    high = progress.get("wait_resolution_high_water", {})
    boundary = high.get("token")
    current = {}
    for head, _ in heads:
        if head["holder"] != role:
            yield head, ()
            continue
        token = f"{head['id']}:{head['wait_resolution']['wait_rev']}"
        if boundary is None:
            yield head, (role,) if token in exact else ()
        else:
            current[token] = head
    if boundary in current:
        total = sum(int(digest(f"wait-resolution-token-v1\0{token}".encode()), 16) for token in current)
        signature = digest(canonical(["wait-resolution-set-v1", role, len(current), f"{total % (1 << 256):064x}"]))
        if signature == high["signature"]:
            exact.update(token for token in current if token <= boundary)
    for token, head in current.items():
        yield head, (role,) if token in exact else ()


def run(project, *, apply=False, report=False, item=None, resolutions=False):
    items = project.work_items
    if (apply and report) or (item is not None and not report):
        raise Denied("Invalid receipt mode")
    root = items.root
    routes = _resolution_routes(project) if resolutions else notices.notice_queues(items)
    if not resolutions and not routes:
        raise Denied("Configure work-notice queues first")
    if not report and not resolutions:
        for name, decl in routes.items():
            for actor in decl.wake:
                require_wake(project, name, actor.removeprefix("role:"))
    queues = QueueStore(root, items.queues)
    with ExitStack() as stack:
        locks = [root / "locks" / name for name in ("records.lock", "queues.lock")]
        _directory(root / "locks")
        absent = []
        for path in locks:
            if _present(path):
                stack.enter_context(lock(path, blocking=False, create=False))
            else:
                absent.append(path)
        stack.enter_context(reuse_owned_locks(locks))
        items.require_native_writer()
        if notices._pending(items):
            raise Denied("Work notice awaits recovery")
        legacy = root / "work-item-receipts"
        backup = root / "work-item-receipts.backup"
        receipts = {}
        if not report:
            control = json.loads(safe_read(root, "control.json", PREVIEW_BYTES), object_pairs_hook=_unique)
            if not isinstance(control, dict) or control.get("paused") is not True:
                raise Denied("Pause the project and stop all writers first")
            if not resolutions and _directory(legacy):
                if _present(backup):
                    raise Denied("Receipt backup already exists")
                receipts = _receipts(legacy)
        count = sum(map(len, receipts.values()))
        heads = _heads(items, receipts, item, resolutions)
        if resolutions and not report:
            # SnapshotStore.get validates the manifest and progress before use.
            heads = _delivery(heads, items.snapshots.get().get("progress", {}))
        marker = root / "work-receipt-append.json"
        result, plan, messages, acks = _scan(items, queues, routes, heads, item, apply, marker,
                                             project=None if report else project)
        # A fresh project may not have used either store yet. Never create a
        # lock for diagnostics; refuse a concurrent first writer instead.
        for path in absent:
            if _present(path):
                raise Denied("Project changed during scan; retry")
            if apply:
                stack.enter_context(lock(path, blocking=False))
        if report:
            return result
        if not resolutions:
            plan["legacy_receipts"] = count
        if not apply:
            return dict(planned=plan, **result)

        def prepare(queue, mid, body, refs):
            request = dict(queue=queue, id=mid, body=body, refs=refs, author="host")
            write_json(marker, queues._fingerprint(request))

        for name, mid, body in messages:
            prepare(name, mid, body, [])
            queues.append(name, body, "host", id=mid)
        for source, role, token in acks:
            prepare(source.ack_queue, token[:32], source.body("role:" + role, token), [source.id])
            if not source.append(queues, role, token):
                raise Denied("Work notice changed during migration")
        if _present(marker):
            marker.unlink()
            sync_dir(root)
        for name, mid, body in messages:
            if not _exists(queues, name, mid, body, []):
                raise Denied("Missing migrated notice")
        for source, role, token in acks:
            if not _exists(queues, source.ack_queue, token[:32], source.body("role:" + role, token), [source.id]):
                raise Denied("Missing migrated acknowledgement")
        if not resolutions and _directory(legacy):
            rename_exclusive(legacy, backup)
            sync_dir(root)
        return dict(migrated=plan, verified=True)


def main(argv=None):
    parser = argparse.ArgumentParser(allow_abbrev=False, description=__doc__)
    parser.add_argument("--project-root", required=True, type=Path)
    parser.add_argument("--config", required=True, type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--apply", action="store_true")
    mode.add_argument("--report", action="store_true")
    parser.add_argument("--resolutions", action="store_true", help="Backfill open wait-resolution notices instead of terminal notices")
    parser.add_argument("--item")
    args = parser.parse_args(argv)
    if args.item is not None and not args.report:
        parser.error("--item requires --report")
    try:
        root = args.project_root
        if root.is_symlink() or args.config.is_symlink() or not args.config.is_file():
            raise Denied("Use a real project directory and configuration file")
        cfg = load(args.config)
        project = Project(cfg, root.name, read_only=True)
        if project.root.resolve(strict=True) != root.resolve(strict=True):
            raise Denied("Project root does not match configuration")
        result = run(project, apply=args.apply, report=args.report, item=args.item, resolutions=args.resolutions)
        print(json.dumps(dict(project=project.name, **result)))
        return 0
    except (MizuError, OSError, ValueError, RecursionError) as exc:
        print(f"work_receipts: {str(exc)[:600]}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
