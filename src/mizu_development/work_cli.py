"""Operator work inventory, maintenance and blocked-item commands."""
from contextlib import closing

from mizu.errors import ConfigError

DEFAULT_CLOSED_ROWS = 10


def add_commands(sub):
    p = sub.add_parser("work-items", help="Inspect work items or open one blocked item as the operator",
                       usage="mizu work-items PROJECT [inventory options]\n"
                             "       mizu work-items open PROJECT ID --expected-rev N --reason TEXT")
    p.set_defaults(driver_command=run)
    p.add_argument("project", help="Managed project name")
    p.add_argument("open_project", nargs="?", metavar="PROJECT", help="Managed project for open")
    p.add_argument("item_id", nargs="?", metavar="ID", help="Exact work-item ID for open")
    p.add_argument("--limit", type=int, help="Items per inventory page (1-100; default: 25)")
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--cursor", default=None, help="Opaque open page continuation from a previous call")
    mode.add_argument("--wait-results", metavar="ID", help="Inspect a worker wait without recording delivery")
    mode.add_argument("--changes", action="store_true", help="Start a bounded current-projection change scan")
    mode.add_argument("--change-cursor", default=None, help="Resume or poll from an opaque change cursor")
    p.add_argument("--closed", type=int, default=None,
                   help=f"Closed page size (1-100; default: {DEFAULT_CLOSED_ROWS}; zero for count without cursor)")
    p.add_argument("--closed-cursor", metavar="TOKEN",
                   help="Page closed inventory (empty token starts; use next_cursor to continue)")
    p.add_argument("--audit", action="store_true",
                   help="Under the record lock, replay every work-item history with full validation and compare it with the current-state index")
    p.add_argument("--repair", action="store_true",
                   help="With --audit, rebuild the current-state index from the history when they diverge")
    opening = p.add_argument_group("open options")
    opening.add_argument("--reason", help="Required nonblank reason (1-4000 characters); preserved verbatim")
    opening.add_argument("--expected-rev", type=int, metavar="N", help="Required current revision of the item")


def run(config, args):
    from mizu.project import Project
    changes = args.changes or args.change_cursor is not None
    if args.project == "open" or any(value is not None for value in (
            args.open_project, args.item_id, args.reason, args.expected_rev)):
        if (args.project != "open" or not args.open_project or args.item_id is None
                or args.reason is None or args.expected_rev is None):
            raise ConfigError("Use mizu work-items open PROJECT ID --expected-rev N --reason TEXT")
        if (changes or args.wait_results is not None or args.audit or args.repair or args.cursor is not None
                or args.closed is not None or args.closed_cursor is not None
                or args.limit is not None):
            raise ConfigError("open cannot be combined with inventory options")
        with closing(Project(config, args.open_project)) as project:
            return project.work_items.transition(
                args.item_id, expected_rev=args.expected_rev, status="open",
                actor="operator", reason=args.reason)
    if args.wait_results is not None:
        if (args.audit or args.repair or args.closed is not None or args.closed_cursor is not None
                or args.limit is not None):
            raise ConfigError("--wait-results cannot be combined with inventory options")
        from mizu_development.work_wait_result_views import observe_project_wait_results
        with closing(Project(config, args.project, read_only=True)) as project:
            return observe_project_wait_results(project, args.wait_results)
    if changes and (args.audit or args.repair or args.closed is not None
                    or args.closed_cursor is not None):
        raise ConfigError("Change reads cannot be combined with --audit, --repair, --closed or --closed-cursor")
    if args.audit and args.closed_cursor is not None:
        raise ConfigError("--audit cannot be combined with --closed-cursor")
    if args.repair and not args.audit:
        raise ConfigError("--repair requires --audit")
    with closing(Project(config, args.project, read_only=not args.audit)) as project:
        if args.audit:
            return project.work_items.audit(repair=args.repair)
        return _inventory(project.work_items, args)


def _inventory(store, args):
    """Inventory or incremental current records, read-only.

    Change mode returns only the history-sequence change page; it never
    computes inventory totals or live waits.

    Schema: ``open`` and ``closed`` bounded pages. The open page keeps the
    exact ``page_open`` ordering, cursor and overflow fields. Closed items
    are newest first, grouped by status only in cursor mode.
    The project must already be opened read-only. Terminal delivery now
    arrives through generic work-notice queues; per-role progress and
    acknowledgement reporting lives in standalone userland tooling.
    """
    page_size = {"limit": args.limit} if args.limit is not None else {}
    if args.changes or args.change_cursor is not None:
        from mizu_development import work_changes
        return work_changes.page(store, cursor=args.change_cursor, **page_size)
    from mizu_development import closed_pages
    open_page = store.page_open(cursor=args.cursor, **page_size)
    limit = args.closed if args.closed is not None else DEFAULT_CLOSED_ROWS
    closed = (closed_pages.page(store, cursor=args.closed_cursor or None, limit=limit)
              if args.closed_cursor is not None else closed_pages.page_readonly(store, limit=limit))
    return {"open": open_page, "closed": closed}
