"""Bounded stage-3 pre-cutover verification gate.

Operator-run userland example, not a product command and not a runtime path::

    python3 examples/development/verify_work_conversion.py --project-root DIR [--pages N] [--catalog-coverage]

DIR is the managed project root; its directory name is the project name used
for the public work-items CLI. ``--pages`` is 1-64 (default 64). Work history uses
at most 512 rows per budget page, fetched as up to 512 non-consuming query
pages per budget page (each up to 64 rows and subject to the 256 KiB response
limit). The gate first
verifies that DIR resolves to the same managed project root selected by the
CLI's private config (``MIZU_CONFIG`` or the platform default).
It refuses a cutover unless the declared work queue reproduces the dedicated
work-item store: it first requires a read-only ``mizu work-items PROJECT --audit``
with a complete index and no divergent entries (or a proven empty source),
then reads the complete open and closed inventories through ``mizu work-items``
with up to 100 rows per page and matches their count to the audit. It replays
each stored item's full chain through the declared conversion and queue replay,
checking represented delivery bindings against exact retained snapshots through
a read-only snapshot lookup; missing binding facts refuse the gate. Every
deterministic converted event and final seal must have matching body
and predecessor refs in queue history. It then compares both current views as
exact canonical JSON
restricted to inventoried ids, refusing queue items absent from the store.

With ``--catalog-coverage``, also prove that the declared catalog has exactly
one valid live candidate for each active source item and nothing stale, extra
or incomplete. The same page count bounds each catalog index read (64 rows
per page); exact work-thread reads keep their own bounds. Global work history
and optional catalog checks use non-consuming queue queries and record no
delivery facts. Keep the source, work queue and catalog evidence quiesced
because the separate reads are not transactional. The gate does not write work
items or queue messages, switch authority or add a runtime migration command.
Lost, incomplete or conflicting evidence is a bounded refusal with exit 1.
Success prints ``{"project": name, "checked": N, "matched": true}`` with
``"catalog_coverage": true`` added only when requested. ``MIZU_CONFIG`` selects
both the root check and CLI configuration; ``PYTHONPATH`` is handled by the
CLI helper in ``convert_work.py``.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

_EXAMPLE_DIR = str(Path(__file__).resolve().parent)
if _EXAMPLE_DIR not in sys.path:
    sys.path.insert(0, _EXAMPLE_DIR)

from convert_work import (  # noqa: E402
    ITEM_ID, IDENTIFIER, ConversionError, bounded, canonical, chain_plan,
    bind_project_root, declaration, integer, read_inventory, selected_config,
)
from mizu.errors import Denied, MizuError  # noqa: E402
from mizu.kernel.queue_query import query_queue  # noqa: E402
from mizu.kernel.queues import QueueStore  # noqa: E402
from mizu.snapshot import open_store  # noqa: E402
from work_catalog import project_catalog  # noqa: E402
from work_view import (  # noqa: E402
    CLOSED, MAX_PAGES, FactLookup, Parser, project, read_global_messages,
)


def parser() -> Parser:
    gate = Parser(description=__doc__.splitlines()[0])
    gate.add_argument("--project-root", required=True, metavar="DIR",
                      help="Managed project root; its name is the project name")
    gate.add_argument("--pages", type=int, default=None,
                      help="Page bound for work history and each catalog index read (1-64; default: 64)")
    gate.add_argument("--catalog-coverage", action="store_true",
                      help="Also verify active catalog coverage on the quiesced project")
    return gate


def chain_rows(root: Path, items: list[str], schema: dict) -> list[dict]:
    """Convert every stored chain into kernel rows with deterministic sequences."""
    rows, seen = [], set()
    for item in items:
        if not isinstance(item, str) or not ITEM_ID.fullmatch(item):
            raise ConversionError("malformed inventory row: invalid work item id")
        converted_project, messages = chain_plan(root, item, schema)
        if converted_project != root.name:
            raise ConversionError("chain conversion named a different project")
        if not isinstance(messages, list):
            raise ConversionError("malformed converted chain")
        for message in messages:
            if not isinstance(message, dict) or not isinstance(message.get("body"), dict):
                raise ConversionError("malformed converted chain row")
            identifier = message.get("id")
            if not isinstance(identifier, str) or identifier in seen:
                raise ConversionError("duplicate converted message id")
            seen.add(identifier)
            row = {"seq": len(rows) + 1, "id": identifier, "body": message["body"], "author": "host"}
            if "refs" in message:
                row["refs"] = message["refs"]
            rows.append(row)
    return rows


def require_chain_rows(expected_rows: list[dict], queue_rows: list[dict]) -> None:
    """Require each deterministic converted event and seal in the queue."""
    actual = {row["id"]: row for row in queue_rows}
    for expected in expected_rows:
        row = actual.get(expected["id"])
        if row is None:
            raise ConversionError("work queue is missing a converted chain message")
        if canonical(row["body"]) != canonical(expected["body"]):
            raise ConversionError("work queue converted chain body does not match the store")
        if canonical(row.get("refs", [])) != canonical(expected.get("refs", [])):
            raise ConversionError("work queue converted chain refs do not match the store")


def checked_view(view: object) -> list[dict]:
    """Validate the ids of a projected current view before comparing it."""
    if not isinstance(view, list):
        raise ConversionError("malformed item view")
    for row in view:
        if not isinstance(row, dict):
            raise ConversionError("malformed item view row")
        item = row.get("item")
        if not isinstance(item, str) or not ITEM_ID.fullmatch(item):
            raise ConversionError("malformed item view id")
    return view


def restricted(view: list[dict], items: list[str]) -> list[dict]:
    """Canonically sort a view restricted to the inventoried item ids."""
    wanted = set(items)
    return sorted((row for row in checked_view(view) if row["item"] in wanted),
                  key=lambda row: row["item"])


def compare_views(store_view: list[dict], queue_view: list[dict], items: list[str]) -> None:
    """Refuse any extra, missing or inexactly projected queue item."""
    queue_ids = {row["item"] for row in checked_view(queue_view)}
    expected_ids = set(items)
    extra = queue_ids - expected_ids
    if extra:
        raise ConversionError("work queue has items absent from the store inventory: "
                              + ", ".join(sorted(extra)))
    missing = expected_ids - queue_ids
    if missing:
        raise ConversionError("work queue is missing stored work items: "
                              + ", ".join(sorted(missing)))
    if canonical(restricted(store_view, expected_ids)) != canonical(
            restricted(queue_view, expected_ids)):
        raise ConversionError("work queue view does not reproduce the stored chain view")


def query_page(store: QueueStore, args: dict) -> dict:
    """Run one authorized, non-consuming queue query for this gate."""
    return query_queue(store, args["queue"], "operator", query=args["query"],
                       cursor=args.get("cursor"))


def require_catalog_coverage(store: QueueStore, schema: dict, source_view: list[dict],
                             pages: int, snapshot_lookup: FactLookup) -> None:
    """Match exhausted, verified catalog discovery to the authoritative replay."""
    def message(identifier):
        try:
            return store.message(identifier, "operator")
        except Denied as exc:
            if exc.args != (f"No message {identifier}",):
                raise
            return None

    catalog = project_catalog(lambda args: query_page(store, args), schema,
                              page_limit=pages, message_lookup=message,
                              snapshot_lookup=snapshot_lookup)
    if catalog["stale"]:
        raise ConversionError("stale catalog candidate for " + catalog["stale"][0]["item"])
    if catalog["incomplete"]:
        gap = catalog["incomplete"][0]
        raise ConversionError(f"incomplete catalog evidence for {gap['item']}: {gap['reason']}")
    uncovered = {row["item"]: row for row in source_view if row["status"] not in CLOSED}
    for candidate in catalog["active"]:
        item = candidate["item"]
        source = uncovered.pop(item, None)
        if source is None:
            raise ConversionError("extra catalog candidate for " + item)
        if canonical(candidate["view"]) != canonical(source):
            raise ConversionError("catalog view does not match the source replay for " + item)
    if uncovered:
        raise ConversionError("missing live catalog candidate for " + min(uncovered))


def main(argv: list[str] | None = None) -> int:
    try:
        args = parser().parse_args(argv)
        supplied = Path(args.project_root)
        name = supplied.name
        if not IDENTIFIER.fullmatch(name):
            raise ConversionError("invalid project name")
        pages = integer(args.pages if args.pages is not None else MAX_PAGES,
                        1, MAX_PAGES, "--pages")
        root = bind_project_root(supplied, name)
        schema = declaration()
        items = [row["id"] for row in read_inventory(name)]
        source_rows = chain_rows(root, items, schema)
        config = selected_config()
        snapshots = open_store(root, config, create_dirs=False)
        snapshot_lookup = snapshots.binding
        expected = project(source_rows, schema, snapshot_lookup=snapshot_lookup)
        store = QueueStore(root, config.queues)
        queue_rows = read_global_messages(lambda request: query_page(store, request), pages)
        actual = project(queue_rows, schema, snapshot_lookup=snapshot_lookup)
        require_chain_rows(source_rows, queue_rows)
        compare_views(expected, actual, items)
        result = {"project": name, "checked": len(items), "matched": True}
        if args.catalog_coverage:
            require_catalog_coverage(store, schema, expected, pages, snapshot_lookup)
            result["catalog_coverage"] = True
        print(json.dumps(result, ensure_ascii=False, sort_keys=True, allow_nan=False))
        return 0
    except (ConversionError, MizuError) as exc:
        print("verify_work_conversion: " + bounded(str(exc)), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
