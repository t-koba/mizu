"""Project ownership and grants for one-shot sandbox commands."""
from contextlib import ExitStack, contextmanager

from . import fs
from .config import load
from .errors import Denied
from .kernel.persistence import access_persistent, identity_for, mount_mode, select_instances


@contextmanager
def command_storage(project, role=None, kind=None):
    """Without a caller, reconcile removals only. Never wait for a live command."""
    from .check_jobs import execution_key

    config = project.config
    declarations = {k: v for k, v in config.persistent.items() if not v.paths}
    execution = {"role": role, "kind": kind}
    selected = [v for v in declarations.values() if role and mount_mode(v, execution)]
    root = project.root / 'persistent'
    if not selected and (role or not root.exists()):
        yield {}
        return
    facts = {'execution': execution_key(config), 'image': config.sandbox.image.rsplit('@', 1)[-1]}
    desired = {k: identity_for(v, facts) for k, v in declarations.items()}

    def validate():
        current = load(config.file)
        if (current.data != config.data or current.persistent != config.persistent
                or execution_key(current) != facts['execution']):
            raise Denied('Persistent configuration changed')

    guard = project.root / 'locks/persistent.lock'
    with ExitStack() as stack:
        with fs.lock(guard, blocking=False):
            if selected:
                validate()
            select_instances(root, desired, guard, (lambda: None) if selected else validate)
            mounts = {v.name: stack.enter_context(access_persistent(
                root, v, facts, execution, exclusive=True, blocking=False)) for v in selected}
        yield mounts
