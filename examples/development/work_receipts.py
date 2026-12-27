"""Build live terminal or wait-resolution notices on a stopped project, or report live queue receipts.

Pause and stop all writers, back up the project, configure the destination
queues (see work_notices.toml), then preview with --config CONFIG --project-root
DATA/projects/NAME. Repeat with --apply and keep stopped until verified. Retry
interrupted applies unchanged. A temporary work-receipt-append.json binds
the exact queue operation eligible for recovery after matching a current route and head.
Every notice is built from the current head with the deterministic live
identity and body; no acknowledgement is ever inherited or created here.
Repeat the build when adding queues; new lanes start unacknowledged.
Terminal preflight checks wake recipients of matched routes only. A route for another
project needs no local assignment unless it matches a current head; every
recipient of a matching route must be reachable before any build.

--resolutions builds held open wait-resolution notices instead of terminal
notices. Under reopen, configure a waking resolution queue
and its [queue_consumers.<queue>] entry for each assigned work-order writer
before building. Only this project's
assigned writers and retained holders are checked, so one shared daemon
configuration may declare disjoint queues for other projects.

--report needs no pause. It checks native identities only, never consumes or
repairs, and refuses pending recovery. Counts are per role and routed queue
(lanes), with up to ten identities per state. Missing means no live notice yet;
pending means the live notice exists but is not yet acknowledged;
acknowledged means the live acknowledgement exists.
unknown_routing counts imported heads for subscribed statuses even if excluded
by creator filters. --report --item ID restricts replay to one chain and gives
exact current acknowledgements per role/queue. Retry on lock contention.
"""
import argparse
import json
import sys
from contextlib import ExitStack, closing
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from mizu_development import work_notices  # noqa: E402
from mizu_development import notices  # noqa: E402
from mizu.config import load  # noqa: E402
from mizu.errors import Denied, MizuError  # noqa: E402
from mizu.fs import (PREVIEW_BYTES, canonical, lock, path_present,  # noqa: E402
                     reuse_owned_locks, safe_read, sync_dir, write_json)
from mizu.kernel.queues import QueueStore  # noqa: E402
from mizu.message_acks import Source  # noqa: E402
from mizu.project import Project  # noqa: E402
from mizu_development.project_config import check_retired_paths  # noqa: E402
from mizu_development.work_history import HISTORY_QUEUE, _directory  # noqa: E402


def _unique(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise Denied("Duplicate JSON key")
    return result


def _exists(queues, queue, mid, body, refs):
    # Native retry checks the exact host request and any journal binding.
    found = queues._retry_append(dict(queue=queue, id=mid, body=body, refs=refs, author="host"))
    if found is None:
        return False
    if "body" not in found or "replaced_by" in found or "replaces" in found:
        raise Denied("Work notice or acknowledgement is no longer live")
    return True


def _scan(items, queues, routes, heads, selected, apply, pending, *, project=None):
    count = 0
    messages = []
    roles = {actor.removeprefix("role:"): dict(pending=0, acknowledged=0, missing=0, unknown_routing=0,
                                               pending_ids=[], acknowledged_ids=[], missing_ids=[])
             for decl in routes.values() for actor in decl.wake}
    result = {"roles": roles}
    if selected:
        result.update(item=selected, acknowledgements={})
    for head, bodies, unknown in notices.receipt_messages(items, routes, heads, project):
        routed = work_notices.bind(queues, head, bodies)
        for actor in unknown:
            roles[actor.removeprefix("role:")]["unknown_routing"] += 1
        for name, (mid, body) in routed.items():
            if pending and pending["id"] == mid:
                if queues._fingerprint(pending) != queues._fingerprint(work_notices._request(name, mid, body)):
                    raise Denied("Unrelated queue mutation awaits recovery")
                pending = None
                present = False
            else:
                present = _exists(queues, name, mid, body, [])
            if not present:
                count += 1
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
                if ack and not present:
                    raise Denied("Acknowledgement without a live work notice")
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
    return result, count, messages


def run(project, *, apply=False, report=False, item=None, resolutions=False):
    items = project.work_items
    if (apply and report) or (item is not None and not report):
        raise Denied("Invalid receipt mode")
    root = items.root
    routes = notices.receipt_routes(project, resolutions)
    queues = QueueStore(root, items.queues)
    with ExitStack() as stack:
        locks = [root / "locks" / name for name in ("records.lock", "queues.lock")]
        _directory(root / "locks")
        absent = []
        for path in locks:
            if path_present(path):
                stack.enter_context(lock(path, blocking=False, create=False))
            else:
                absent.append(path)
        stack.enter_context(reuse_owned_locks(locks))
        check_retired_paths(root)
        if path_present(items.root / work_notices.INTENT_NAME):
            raise Denied("Work notice awaits recovery")
        if not report:
            control = json.loads(safe_read(root, "control.json", PREVIEW_BYTES), object_pairs_hook=_unique)
            if not isinstance(control, dict) or control.get("paused") is not True:
                raise Denied("Pause the project and stop all writers first")
        heads = notices.receipt_heads(items, item, resolutions)
        marker = root / "work-receipt-append.json"
        with queues._preflight_history(HISTORY_QUEUE) as intent:
            pending = None
            if intent is not None:
                pending = intent["message"]
                if (not apply or intent.get("id_generated") is not False or "id" not in pending
                        or "operation" not in intent or intent.get("legacy")
                        or pending["queue"] not in routes or not path_present(marker)
                        or safe_read(root, marker.name, PREVIEW_BYTES) != canonical(queues._fingerprint(pending))):
                    raise Denied("Queue mutation awaits recovery")
            result, count, messages = _scan(items, queues, routes, heads, item, apply, pending,
                                            project=None if report else project)
        # A fresh project may not have used either store yet. Never create a
        # lock for diagnostics; refuse a concurrent first writer instead.
        for path in absent:
            if path_present(path):
                raise Denied("Project changed during scan; retry")
            if apply:
                stack.enter_context(lock(path, blocking=False))
        if report:
            return result
        if not apply:
            return dict(planned=count, **result)

        if pending:
            queues._recover()
        for name, mid, body in messages:
            if pending and pending["id"] == mid:
                continue
            write_json(marker, queues._fingerprint(work_notices._request(name, mid, body)))
            queues.append(name, body, "host", id=mid)
        if path_present(marker):
            marker.unlink()
            sync_dir(root)
        for name, mid, body in messages:
            if not _exists(queues, name, mid, body, []):
                raise Denied("Missing built notice")
        return dict(built=count, verified=True)


def main(argv=None):
    parser = argparse.ArgumentParser(allow_abbrev=False, description=__doc__)
    parser.add_argument("--project-root", required=True, type=Path)
    parser.add_argument("--config", required=True, type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--apply", action="store_true")
    mode.add_argument("--report", action="store_true")
    parser.add_argument("--resolutions", action="store_true", help="Build open wait-resolution notices instead of terminal notices")
    parser.add_argument("--item")
    args = parser.parse_args(argv)
    if args.item is not None and not args.report:
        parser.error("--item requires --report")
    try:
        root = args.project_root
        if root.is_symlink() or args.config.is_symlink() or not args.config.is_file():
            raise Denied("Use a real project directory and configuration file")
        cfg = load(args.config)
        with closing(Project(cfg, root.name, read_only=True)) as project:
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
