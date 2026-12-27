"""Partial Context and live-tree boundary fencing; no runner or quiescence authority.

The host may inject a private reservation projection: id, owner, status and
request.source_snapshot. Additional trusted store fields are ignored. None
means no gate; every other value must validate or all calls are refused. The
view is never accepted from tool arguments. The private admitted-parent
handoff refreshes it under the Context dispatch mutex; ordinary access checks
do not look up durable state. This gate alone is not workspace exclusion.
"""
from .delegation_jobs import RESERVED_STATES
from .errors import Denied
from .fs import DIGEST
from .protocol import DEFINITIONS, DRIVER_CALL_OPERATION, child_definition, validate

# Transport cannot invoke native tools. A deployment may select only these
# non-tree host operations and its own registered handlers during the loan.
_TRANSPORT = frozenset({"_hello", "_budget", "_model_usage", "_request_done"})
_NON_TREE = frozenset({"fetch", "probe", "search", "result_read", "research_read", "research"})


def check_access(view, role_name, snapshot, operation, arguments, deployment=None):
    if view is None:
        if operation == "child" and isinstance(arguments, dict) and "source_snapshot" in arguments:
            raise Denied("Consultation source_snapshot requires a trusted reservation")
        return  # No policy I/O or change to ordinary authorization.
    if deployment is None:
        raise Denied("Reservation access policy is unavailable")
    if (not isinstance(view, dict) or not isinstance(view.get("id"), str)
            or not DIGEST.fullmatch(view["id"]) or view.get("owner") != role_name
            or not isinstance(view.get("status"), str)
            or view["status"] not in RESERVED_STATES
            or not isinstance(view.get("request"), dict)):
        raise Denied("Reservation state is unknown or belongs to another role")
    source = view["request"].get("source_snapshot")
    if not isinstance(source, str) or not DIGEST.fullmatch(source):
        raise Denied("Reservation source snapshot is unknown")
    if not isinstance(operation, str) or not isinstance(arguments, dict):
        raise Denied("Invalid reserved operation")
    if operation in _TRANSPORT:
        return
    if operation == "diff" and isinstance(snapshot, dict) and snapshot.get("id") == source:
        return
    if operation == "child":
        validate(arguments, child_definition(("consult",))[1])
        if arguments.get("source_snapshot") == source:
            return
    # A deployment name collision cannot reclassify a host or bridge call.
    if operation in _NON_TREE or (operation not in DEFINITIONS and operation != DRIVER_CALL_OPERATION
                                  and not operation.startswith("_") and operation in deployment.tool_handlers()):
        if deployment.reservation_allows(operation, arguments):
            return
    if operation == "delegate_join":
        # Only the exact reserved job; the ledger, not the model, owns the result.
        validate(arguments, DEFINITIONS[operation][1])
        if arguments["job_id"] == view["id"]:
            return
    # finish has no exact-job wait; missing/mismatched snapshot inputs deny.
    # Neither a native tool grant nor an unknown operation bypasses this fence.
    raise Denied("Operation is unavailable while the workspace is reserved")


def refuse_live_tree(view, operation):
    """Fail closed before a live-workspace capture or child access.

    The view is an internal host binding. Any non-null value means access may
    be reserved, including malformed or stale views; callers must not infer
    release from missing fields or terminal execution alone.
    """
    if view is not None:
        raise Denied(f"{operation} is unavailable while workspace access may be reserved")
