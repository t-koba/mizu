"""Development notice production before admission and dispatch sample queues."""
from mizu.errors import MizuError
from . import wait_resolutions


def prepare(project, role_name, config, *, role=None):
    try:
        wait_resolutions.prepare(project, role_name, config=config, role=role)
    except (MizuError, OSError, ValueError, TypeError, KeyError, AttributeError,
            OverflowError, RecursionError):
        # Unavailable proof must not suppress independent wakes.
        pass
