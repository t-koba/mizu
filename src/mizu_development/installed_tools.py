"""Development operations installed into Context dispatch and run accounting."""
from mizu.errors import Denied
from . import vcs_mutations, vcs_protocol, vcs_read_tool, vcs_request_tool, vcs_upstream_poll
from . import work_protocol, work_tools
from .vcs_request_tool import RunActivity


# Each registered handler supplies both the shipped wire shape and its
# deployment-specific listing. Historical readers use the former.
_OPERATIONS = {
    "ready_work_read": (work_protocol, work_tools.ready),
    "work_order_read": (work_protocol, work_tools.order_read),
    "work_items_read": (work_protocol, work_tools.read),
    "work_items_create": (work_protocol, work_tools.create),
    "work_items_transition": (work_protocol, work_tools.transition),
    "work_items_reopen": (work_protocol, work_tools.reopen),
    "work_order": (work_protocol, work_tools.order),
    "sync": (vcs_protocol, vcs_upstream_poll.sync),
    "vcs_request": (vcs_protocol, vcs_request_tool.request),
    "vcs_read": (vcs_protocol, vcs_read_tool.read),
    "vcs_publish": (vcs_protocol, vcs_mutations.publish),
    "vcs_retire": (vcs_protocol, vcs_mutations.retire),
    "vcs_dispose": (vcs_protocol, vcs_mutations.dispose),
}
DEFINITIONS = {name: family.definition(name) for name, (family, _) in _OPERATIONS.items()}
INDIRECT_CAPABILITIES = work_protocol.STATE_READ_CAPABILITIES
GRANTED_MANUALS = work_protocol.GRANTED_MANUALS
_CONTROL_PLANE = frozenset({
    "fetch", "probe", "search", "result_read", "research_read", "research",
    "work_items_read", "work_items_create", "work_items_transition", "work_order",
})


def reservation_allows(operation, arguments):
    if operation == "vcs_read":
        # Direct dispatch also validates before the first handler side effect.
        from mizu.protocol import validate

        validate(arguments, DEFINITIONS[operation][1])
        return arguments.get("op") in vcs_protocol.RESERVATION_READS
    return operation in _CONTROL_PLANE


def definition(name, config, role):
    family, _ = _OPERATIONS[name]
    return family.definition(name, config, role)


def _check_request(context, operation, args):
    from mizu.protocol import grant_aware_definition, operation_allowed, validate
    capabilities = context.role.capabilities
    if not operation_allowed(operation, capabilities, context.config.deployment):
        raise Denied(f"Role has no capability: {operation}")
    if _OPERATIONS[operation][0] is work_protocol:
        work_tools.check_source(context)
        contract = grant_aware_definition(operation, capabilities, context.config, context.role)
        if contract is None:
            raise Denied(f"{operation} unavailable under the work history and role contracts")
    else:
        contract = DEFINITIONS[operation]
    validate(args, contract[1])


def _checked(operation, handler):
    def checked(context, args):
        _check_request(context, operation, args)
        return handler(context, args)
    return checked


HANDLERS = {name: _checked(name, handler) for name, (_, handler) in _OPERATIONS.items()}


def is_observational(operation: str, result) -> bool:
    """Reads, unsuccessful batches and exact creation retries do not advance work."""
    return (operation in ("vcs_read", "ready_work_read", "work_order_read", "work_items_read")
            or (operation == "work_items_create" and isinstance(result, dict)
                and result.get("created") is False)
            or (operation == "work_items_transition" and isinstance(result, dict)
                and "results" in result and not any("rev" in row for row in result["results"])))
