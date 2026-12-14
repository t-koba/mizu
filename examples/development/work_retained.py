"""Check retained work catalog coverage, diagnose waits or verify smoke ownership."""
from __future__ import annotations

import datetime as dt
import json
import sqlite3
import sys
import tomllib
from collections import Counter
from contextlib import ExitStack
from functools import cache
from heapq import nsmallest
from pathlib import Path

from work_records import (
    ConversionError, bind_project_root, bounded, canonical, integer, selected_config,
    CHAIN_SEAL_REASON, SCHEMA_FILE, check_work_policy, declaration,
    chain_event_version, timestamp,
)
from work_object_liveness import target_verdict
from work_object_waits import object_wait_target
from work_outside_fact_liveness import observe_outside_fact_wait
from work_wait_shapes import validate_code_change_wait, validate_deadline_wait
import work_smoke_refs
from mizu import smoke_retention as retention
from mizu.errors import Busy, Denied, MizuError
from mizu.fs import lock, reuse_owned_locks, sync_dir, write_json
from mizu.kernel.query import INTEGER_LIMIT
from mizu.kernel.queue_query import query_queue
from mizu.kernel.queues import QueueStore, parse_queues
from mizu.smoke_refs import project_record_lock, shared_lock
from mizu.snapshot import open_store
from work_catalog import project_catalog
from work_view import (
    CLOSED, MAX_PAGES, MAX_QUERY_PAGES_PER_BUDGET, PAGE_LIMIT, FactLookup,
    Parser, is_digest, project, read_global_messages,
)

INVENTORY_PAGE_ROWS = 100

MAX_HISTORY_PAGES = min((INTEGER_LIMIT - 1) // PAGE_LIMIT,
                        sys.maxsize // MAX_QUERY_PAGES_PER_BUDGET)


def query_page(store: QueueStore, args: dict, *, inspect_retained=False) -> dict:
    """Run one authorized, non-consuming queue query for this gate."""
    return query_queue(store, args["queue"], "operator", query=args["query"],
                       cursor=args.get("cursor"), inspect_retained=inspect_retained)


def message_reader(store):
    def message(identifier):
        try:
            return store.message(identifier, "operator", no_recovery=True)
        except Denied as exc:
            if exc.args != (f"No message {identifier}",):
                raise
            return None

    return message


def read_catalog(store: QueueStore, schema: dict, pages: int, snapshot_lookup: FactLookup,
                 *, inspect_retained=False) -> dict:
    catalog = project_catalog(lambda args: query_page(store, args, inspect_retained=inspect_retained),
                              schema,
                              page_limit=pages, message_lookup=message_reader(store),
                              snapshot_lookup=snapshot_lookup)
    if catalog["stale"]:
        raise ConversionError("stale catalog candidate for " + catalog["stale"][0]["item"])
    if catalog["incomplete"]:
        gap = catalog["incomplete"][0]
        raise ConversionError(f"incomplete catalog evidence for {gap['item']}: {gap['reason']}")
    return catalog


def require_catalog_coverage(catalog, retained_views):
    """Match exhausted, verified catalog discovery to complete retained work replay."""
    if (catalog["item_filter"] is not None or catalog["coverage_incomplete"] is not False
            or not isinstance(catalog["active"], list)):
        raise ConversionError("incomplete global catalog")
    owners = {}
    uncovered = {row["item"]: row for row in retained_views if row["status"] not in CLOSED}
    for candidate in catalog["active"]:
        item = candidate["item"]
        source = uncovered.pop(item, None)
        if source is None:
            raise ConversionError("extra catalog candidate for " + item)
        if canonical(candidate["view"]) != canonical(source):
            raise ConversionError("catalog view does not match retained replay for " + item)
        owners[item] = source
    if uncovered:
        raise ConversionError("missing live catalog candidate for " + min(uncovered))
    return owners


def retained_work(store, schema, pages, snapshot_lookup):
    """Prove every sequence through the published head under the caller's queue lock."""
    budget = pages * PAGE_LIMIT
    head = None

    def history(request):
        nonlocal head
        # An upper bound requests the kernel high-water mark. One beyond
        # budget distinguishes overflow even when pruning hides entire pages.
        query = dict(request["query"], where={"op": "le", "field": "seq", "value": budget + 1})
        page = query_page(store, dict(request, query=query), inspect_retained=True)
        fence = page.get("high_water")
        if type(fence) is not int or not 0 <= fence <= budget or head not in (None, fence):
            raise ConversionError("invalid or over-budget retained work head")
        head = fence
        return page

    rows = read_global_messages(history, pages)
    if len(rows) != head or any(row["seq"] != n for n, row in enumerate(rows, 1)):
        raise ConversionError("gap in retained work history")
    views = project(rows, schema, snapshot_lookup=snapshot_lookup,
                    message_lookup=message_reader(store),
                    queue_query=lambda args: query_page(store, args, inspect_retained=True))
    # Ordinary replay can skip unsupported inventories or select an older
    # complete generation despite a partial successor.
    known = {view["item"] for view in views}
    tails = {}
    sealed = set()
    for row in rows:
        body = row["body"]
        item = body["item"]
        if item not in known:
            raise ConversionError("unprojected retained work item " + item)
        if row["author"] == "host":
            version = chain_event_version(item, body["rev"], body["kind"], row["id"])
            if version:
                tails[item, version] = row["id"]
            elif body.get("reason") == CHAIN_SEAL_REASON:
                sealed.update(row["refs"])
    if not sealed.issuperset(tails.values()):
        raise ConversionError("unsealed retained work generation")
    return views


def retained_catalog(stack, root, config, schema, pages, history_pages, *, identity=None, records_held=False):
    """Keep the verified observation locked until the caller closes stack."""
    history_pages = history_budget(pages, history_pages)
    locks = root / "locks"
    for filename in ("work-action.lock", "publication.lock"):
        stack.enter_context(lock(locks / filename, blocking=False))
    if not records_held:
        stack.enter_context(project_record_lock(root, blocking=False))
    if identity is not None and retention.project_identity(root) != identity:
        raise ConversionError("managed project changed during catalog scan")
    snapshots = open_store(root, config, create_dirs=False)
    store = QueueStore(root, config.queues)
    queues = locks / "queues.lock"
    stack.enter_context(lock(queues, blocking=False))
    # Share only immutable binding facts under publication + queue locks.
    # Indexed threads and complete history must still be read independently.
    binding = cache(snapshots.binding)
    with reuse_owned_locks([queues]):
        catalog = read_catalog(store, schema, pages, binding, inspect_retained=True)
        views = retained_work(store, schema, history_pages, binding)
    return catalog, require_catalog_coverage(catalog, views), views, snapshots


def ready_fact_budget():
    try:
        policy = SCHEMA_FILE.with_name("work_policy.toml")
        budget = tomllib.loads(policy.read_text(encoding="utf-8")).get("ready_fact_budget")
    except (OSError, ValueError):
        return None
    return budget if type(budget) is int and budget >= 0 else None


def outside_observer(store, budget):
    """Charge once per supported observation, including failed reads."""
    def observe(wait):
        failure = "malformed_wait"

        def query(args):
            nonlocal budget, failure
            if "cursor" not in args:
                if not budget:
                    failure = "budget_exhausted" if budget == 0 else "missing_evidence"
                    raise ConversionError(failure)
                budget -= 1
            failure = "missing_evidence"
            return query_page(store, args, inspect_retained=True)

        try:
            result = observe_outside_fact_wait(query, wait, store.queues)
        except ConversionError:
            return "unknown", failure
        return result["status"], result["reason"]

    return observe


def retained_liveness(wait, targets, now, published_digest, outside):
    if wait is None:
        return "none", "no_wait"
    try:
        target = object_wait_target(wait)
        if target is not None:
            if target not in targets:
                # Retained inventory cannot prove authoritative absence
                # (e.g. an active native target never converted).
                return "unknown", "target_absent_from_catalog"
            verdict = target_verdict(targets[target])
            return verdict["status"], verdict["reason"]
        if wait["kind"] == "outside_fact":
            return outside(wait)
        if wait["kind"] == "deadline":
            if validate_deadline_wait(wait) != wait:
                return "unknown", "malformed_wait"
            if now >= timestamp(wait["at"], "catalog deadline"):
                return "due", "deadline_due"
            return "pending", "deadline_pending"
        if wait["kind"] == "code_change":
            baseline = validate_code_change_wait(wait)["digest"]
            current = published_digest()
            if not is_digest(current):
                return "unknown", "missing_evidence"
            if current != baseline:
                return "due", "code_changed"
            return "pending", "code_unchanged"
    except ConversionError:
        return "unknown", "malformed_wait"
    return "unknown", "unsupported_kind"


def catalog_status(root, schema, pages, history_pages, *, coverage_only=False):
    """Diagnose retained waits only; native work may also exist outside the catalog."""
    config = selected_config()
    identity = retention.project_identity(root)
    with retention.project_lifecycle_lock(config.data, root, identity), ExitStack() as stack:
        _, owners, views, snapshots = retained_catalog(
            stack, root, config, schema, pages, history_pages, identity=identity)

        if coverage_only:
            return {"project": root.name, "checked": len(owners), "catalog_coverage": True}
        stack.enter_context(reuse_owned_locks([root / "locks" / "queues.lock"]))
        outside = outside_observer(QueueStore(root, config.queues), ready_fact_budget())

        @cache
        def published_digest():
            try:
                return snapshots.get().get("code_digest")
            except Busy:
                raise
            except (MizuError, OSError, ValueError):
                return None

        now = dt.datetime.now(dt.timezone.utc)
        targets = {view["item"]: view for view in views}
        blocked, held = Counter(), Counter()
        counts = {"due": 0, "pending": 0, "impossible": 0, "unknown": 0}
        page = dict.fromkeys(nsmallest(INVENTORY_PAGE_ROWS, owners))
        for item, view in owners.items():
            wait = view.get("wait")
            kind = (wait or {}).get("kind")
            if view["status"] == "blocked":
                blocked[kind or "none"] += 1
            elif view["status"] == "doing" and view.get("holder") and kind:
                held[kind] += 1
            state, reason = retained_liveness(wait, targets, now, published_digest, outside)
            if state != "none":
                counts[state] += 1
            if item in page:
                page[item] = {"item": item, "rev": view["rev"], "status": view["status"],
                              "holder": view.get("holder"), "kind": kind,
                              "liveness": state, "liveness_reason": reason}
        if retention.project_identity(root) != identity:
            raise ConversionError("managed project changed during catalog scan")
    rows = list(page.values())
    overflow = len(owners) - len(rows)
    return {"project": root.name, "catalog_status": True, "active": len(owners),
            "blocked_by_kind": dict(blocked), "held_doing_by_kind": dict(held),
            "liveness_counts": counts,
            "items": rows, "overflow_count": overflow, "truncated": bool(overflow),
            "inventory_complete": True, "evidence_complete": counts["unknown"] == 0}


def smoke_owner_provider(config, *, pages=MAX_PAGES, history_pages=None, staged=False):
    """Catalog ownership for isolated handoff and restore rehearsals only."""
    try:
        schema = declaration()
        history_budget(pages, history_pages)
    except ConversionError as exc:
        raise Denied(bounded(str(exc))) from exc

    def owners(metadata, root):
        parent = config.data / ("staging/projects" if staged else "projects")
        if (metadata.data != config.data or root.parent != parent
                or (staged and not root.name.startswith(".restore-"))):
            raise Denied("Smoke catalog outside configured data root")
        try:
            # Apply already owns records; never wait for an earlier lock.
            with ExitStack() as stack:
                _, views, _, _ = retained_catalog(stack, root, config, schema, pages, history_pages, records_held=True)
            for item, view in views.items():
                wait = view.get("wait") or {}
                yield item, view.get("smoke_refs", []), wait.get("smoke_refs", [])
        except Busy:
            raise
        except (ConversionError, MizuError, OSError, ValueError, LookupError, TypeError,
                AttributeError, RecursionError, sqlite3.Error) as exc:
            raise Denied("Cannot establish complete smoke ownership: " + bounded(str(exc))) from exc

    return owners


def require_paused(metadata, root):
    control = metadata.read(root / "control.json", fresh=True)
    if control.get("paused") is not True or control.get("armed") is not False:
        raise ConversionError("smoke handoff requires a paused, unarmed project")


def activation_command(stack, config, metadata, root, name, pairs):
    from mizu.project import Project
    from mizu.storage import quiescent

    provider = retention.configured_providers(config).get(name)
    if provider is None:
        raise ConversionError("unconfigured smoke ownership provider")
    expected = parse_queues(tomllib.loads(SCHEMA_FILE.read_text(encoding="utf-8"))["queues"])
    check_work_policy(root, config.queues.get("work"), expected["work"], activate=True)
    stack.enter_context(lock(root / "locks/control.lock", blocking=False))
    project = Project(config, root.name, read_only=True)
    require_paused(metadata, root)
    previous = retention._marker_name(metadata, root)
    if previous not in (None, name):
        raise ConversionError("conflicting smoke ownership marker")
    # The command acquires work-action, publication and queue locks itself.
    # Quiescence holds records and excludes project runners through commit.
    stack.enter_context(quiescent(project))
    command = {}

    def remember(_, item, refs, wait_refs):
        command[item] = set(refs), set(wait_refs)

    retention._owner_refs(metadata, root, provider(metadata, root), [0], pairs, remember)
    return previous, command


def smoke_parity(root: Path, schema: dict, pages: int, history_pages=None, *, activate=None) -> dict:
    config = selected_config()
    data = config.data
    metadata = retention.Metadata(data, budgets=retention.Budgets.from_limits(config.limits))
    identity = retention.project_identity(root)

    def revalidate(expected):
        if (retention.project_identity(root) != identity
                or retention._marker_name(metadata, root, fresh=True) != expected):
            raise ConversionError("managed project or smoke marker changed during scan")

    with retention.retention_apply_lock(data), ExitStack() as stack:
        with shared_lock(data):
            paths = retention.entries(data / "validation/pairs", metadata.budgets.pairs, optional=True)
        pairs = {path.name: retention.read_pair(metadata, path.name) for path in paths}
        stack.enter_context(retention.project_lifecycle_lock(data, root, identity))
        if activate is not None:
            previous, command = activation_command(stack, config, metadata, root, activate, pairs)
            revalidate(previous)
        catalog, owners, _, _ = retained_catalog(stack, root, config, schema, pages, history_pages,
                                                 identity=identity, records_held=activate is not None)
        pins = work_smoke_refs.collect_refs(catalog, pairs, max_refs=metadata.budgets.refs)

        def compare(_, item, refs, wait_refs):
            view = owners.pop(item, None)
            if view is None:
                raise ConversionError("missing live catalog candidate for " + item)
            native = set(refs), set(wait_refs)
            wait = view.get("wait") or {}
            if native != (set(view.get("smoke_refs", [])), set(wait.get("smoke_refs", []))):
                raise ConversionError("smoke pin ownership mismatch for " + item)
            if activate is not None and command.pop(item, None) != native:
                raise ConversionError("command ownership mismatch for " + item)

        if activate is None:
            retention.collect_refs(metadata, pairs, roots=[root], on_live=compare)
        else:
            native = retention.native_owners(metadata, root, require_clean=True)
            retention._owner_refs(metadata, root, native, [0], pairs, compare)
            if command:
                raise ConversionError("extra command owner for " + min(command))
        if owners:
            raise ConversionError("extra live catalog candidate for " + min(owners))
        result = {"project": root.name, "checked": len(catalog["active"]),
                  "pins": len(pins), "smoke_parity": True}
        if activate is not None:
            if selected_config() != config:
                raise ConversionError("configuration changed during handoff")
            require_paused(metadata, root)
            revalidate(previous)
            if previous is None:
                marker = {"version": 1, "provider": activate}
                metadata.check_record_budget(len(canonical(marker)))
                write_json(root / "smoke-ownership.json", marker, exclusive=True)
            else:
                sync_dir(root)  # Retry a possibly interrupted directory sync, never replace.
            revalidate(activate)
            result["smoke_provider"] = activate
        return result


def add_page_arguments(parser):
    parser.add_argument("--pages", type=int, default=MAX_PAGES,
                        help="Pages per catalog index and default history budget (1-64; default: 64)")
    parser.add_argument("--history-pages", type=int,
                        help="Positive work history budget in 512-row pages (default: --pages)")


def history_budget(pages, history_pages):
    integer(pages, 1, MAX_PAGES, "--pages")
    return pages if history_pages is None else integer(history_pages, 1, MAX_HISTORY_PAGES, "--history-pages")


def main(argv: list[str] | None = None) -> int:
    parser = Parser(allow_abbrev=False, description=__doc__)
    parser.add_argument("--project-root", required=True, type=Path, metavar="DIR")
    add_page_arguments(parser)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--catalog-coverage", action="store_true",
                      help="Compare active candidates with complete retained queue replay")
    mode.add_argument("--catalog-status", action="store_true",
                      help="Report retained active inventory and local wait diagnostics")
    mode.add_argument("--smoke-parity", action="store_true",
                      help="Compare live smoke pin ownership with native owners")
    mode.add_argument("--activate-smoke", metavar="NAME",
                      help="Transfer smoke ownership to a configured provider (isolated fixture only)")
    try:
        args = parser.parse_args(argv)
        history = history_budget(args.pages, args.history_pages)
        root = bind_project_root(args.project_root, args.project_root.name)
        schema = declaration()
        if args.catalog_status or args.catalog_coverage:
            result = catalog_status(root, schema, args.pages, history, coverage_only=args.catalog_coverage)
        else:
            result = smoke_parity(root, schema, args.pages, history, activate=args.activate_smoke)
        print(json.dumps(result, ensure_ascii=False, sort_keys=True, allow_nan=False))
        return 0
    except (ConversionError, MizuError, OSError, ValueError, sqlite3.Error) as exc:
        print("work_retained: " + bounded(str(exc)), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
