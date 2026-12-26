"""Development operations installed into Context dispatch and run accounting."""
from mizu.errors import Denied
from mizu.protocol import operation_allowed, validate

from . import vcs_mutations, vcs_protocol, vcs_read_tool, vcs_request_tool, vcs_upstream_poll, work_tools
from .vcs_request_tool import RunActivity


def _vcs(operation, handler):
    """Check the wire contract even when dispatched directly by the host."""
    _, schema = vcs_protocol.TOOLS[operation]

    def checked(context, args):
        if not operation_allowed(operation, context.role.capabilities):
            raise Denied(f"Role has no capability: {operation}")
        validate(args, schema)
        return handler(context, args)

    return checked


def is_observational(operation: str, result) -> bool:
    """Reads, unsuccessful batches and exact creation retries do not advance work."""
    return (operation in ("vcs_read", "ready_work_read", "work_order_read", "work_items_read")
            or (operation == "work_items_create" and isinstance(result, dict)
                and result.get("created") is False)
            or (operation == "work_items_transition" and isinstance(result, dict)
                and "results" in result and not any("rev" in row for row in result["results"])))


HANDLERS = {
    "ready_work_read": work_tools.ready,
    "work_order_read": work_tools.order_read,
    "work_items_read": work_tools.read,
    "work_items_create": work_tools.create,
    "work_items_transition": work_tools.transition,
    "work_items_reopen": work_tools.reopen,
    "work_order": work_tools.order,
}
HANDLERS.update({name: _vcs(name, handler) for name, handler in {
    "sync": vcs_upstream_poll.sync,
    "vcs_request": vcs_request_tool.request,
    "vcs_read": vcs_read_tool.read,
    "vcs_publish": vcs_mutations.publish,
    "vcs_retire": vcs_mutations.retire,
    "vcs_dispose": vcs_mutations.dispose,
}.items()})
