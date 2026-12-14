"""Optional top-level projections of stored events, before wait expansion."""
from mizu.errors import Denied
from mizu.kernel.queues import QueueField
from .completion import POLICIES

SUPPORTED = {
    "status": QueueField("status", "string", max=7,
                         values=("open", "doing", "blocked", "done", "dropped")),
    "actor": QueueField("actor", "string", max=63),  # mizu.fs.ID
    "completion_policy": QueueField("completion_policy", "string", max=max(map(len, POLICIES)),
                                    values=POLICIES),
}


def split(record, fields):
    """Leave absent and null keys distinct. Queue append validates the values."""
    stripped = record.copy()
    return stripped, {key: stripped.pop(key) for key in SUPPORTED.keys() & fields.keys()
                      if stripped.get(key) is not None}


def join(record, body):
    """Restore a canonical record from a schema-checked body, including old unsplit rows."""
    values = {key: body[key] for key in SUPPORTED.keys() & body.keys()}
    if values.keys() & record.keys():
        raise Denied("Duplicate lifted work-history field")
    return record | values if values else record
