"""Submit one exact blocked-to-open request, without reading work state.

Operator-run userland example, not a product command and not a runtime path::

    python3 examples/development/submit_work_open_request.py PROJECT \\
        --item wi_<32hex> --expected-rev N --reason TEXT --request-id <32hex>

``MIZU_CONFIG`` selects a non-default private config; otherwise the CLI's
platform default applies. The project name must match the configured project
root used by the public queue CLI. The item id must match ``wi_<32hex>``
exactly, the expected revision must satisfy ``1 <= N < 256`` (the declared
``work_open_requests`` bound), the reason must be nonblank text of at most
4000 characters (kept verbatim, including whitespace), and the request id must
be exactly 32 lowercase hex characters. The same request id with the same
body and refs retries byte-identically through the kernel's caller-id
deduplication; the same id with different content is refused without writing.

The helper validates the body with ``work_open_requests.request_body`` and the
id with ``work_open_requests.check_request_id``, so the schema rules live in
one place, then appends exactly one message to the configured
``work_open_requests`` queue as ``operator`` with no refs. It never reads or
writes the ``work`` or ``work_open_results`` queues and never touches the
dedicated work-item store: the existing ``mizu work-items open`` command keeps
its store authority. Success prints only the submission state, never a claim
that the item reopened::

    {"project": name, "queue": "work_open_requests",
     "request_id": id, "submitted": true}

The worker still applies the request at the exact expected revision; read the
deterministic outcome with
``python3 examples/development/work_view.py PROJECT --open-request-result REQUEST_ID``.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

_EXAMPLE_DIR = str(Path(__file__).resolve().parent)
if _EXAMPLE_DIR not in sys.path:
    sys.path.insert(0, _EXAMPLE_DIR)

from mizu_development.work_records import (  # noqa: E402
    ConversionError,
    IDENTIFIER,
    bounded,
    configured_project_root,
    selected_config,
)
from mizu.kernel.queues import QueueStore  # noqa: E402

from mizu_development import work_open_requests  # noqa: E402


class Parser(argparse.ArgumentParser):
    """Turn argument failures into the same bounded exit as replay failures."""

    def error(self, message):
        raise ConversionError("argument error: " + bounded(message))


def parser() -> argparse.ArgumentParser:
    cli = Parser(description=__doc__.splitlines()[0])
    cli.add_argument("project", help="Managed project name")
    cli.add_argument("--item", required=True, metavar="WI_ID",
                     help="Exact work-item id (wi_<32hex>)")
    cli.add_argument("--expected-rev", required=True, type=int, metavar="N",
                     help="Required current revision of the item (1-255)")
    cli.add_argument("--reason", required=True,
                     help="Nonblank reason (1-4000 characters); preserved verbatim")
    cli.add_argument("--request-id", "--id", dest="request_id", required=True,
                     metavar="REQUEST_ID",
                     help="Explicit message id (32 hex) for byte-identical retries")
    return cli


def submit(store: QueueStore, *, item: str, expected_rev: int,
           reason: str, request_id: str) -> dict:
    """Append one operator open request; exact retries return the same row."""
    body = work_open_requests.request_body(item, expected_rev, reason)
    identifier = work_open_requests.check_request_id(request_id)
    return store.append(work_open_requests.REQUESTS, body, "operator",
                        id=identifier)


def open_queues(project: str) -> QueueStore:
    """Open the configured project queue store without touching work state."""
    if not isinstance(project, str) or not IDENTIFIER.fullmatch(project):
        raise ConversionError("invalid project name")
    config = selected_config()
    root = configured_project_root(project)
    return QueueStore(root, config.queues)


def main(argv: list[str] | None = None) -> int:
    try:
        args = parser().parse_args(argv)
        store = open_queues(args.project)
        row = submit(store, item=args.item, expected_rev=args.expected_rev,
                     reason=args.reason, request_id=args.request_id)
        if row.get("id") != args.request_id or row.get("queue") != work_open_requests.REQUESTS:
            raise ConversionError("open request append did not return the exact request")
        print(json.dumps({"project": args.project,
                          "queue": work_open_requests.REQUESTS,
                          "request_id": args.request_id,
                          "submitted": True},
                         ensure_ascii=True, sort_keys=True))
        return 0
    except ConversionError as exc:
        print("submit_work_open_request: " + bounded(str(exc)), file=sys.stderr)
        return 1
    except Exception as exc:  # noqa: BLE001 - fail closed on kernel denials
        from mizu.errors import Denied  # noqa: E402

        detail = bounded(exc.args[0] if isinstance(exc, Denied) and exc.args else exc)
        print("submit_work_open_request: " + detail, file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
