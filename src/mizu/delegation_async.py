"""Mizu-owned single-child in-process delegation start/join over the job ledger.

This is the opt-in async entrypoint, not a scheduler or a general runner. The
child is an ephemeral Engine execution thread inside the admitted caller
process: it holds its own slot, shares the caller's workspace lease and spend, and
uses the durable reservation ledger as its only durable state. No external
scope, worktree, container or background process is created by this module.
Capabilities that could create them are refused before launch.

The durable claim precedes the thread. Recovery never relaunches a claimed job;
a lost process leaves the reservation held and join stays pending. Handback
commits only after child execution has ended, every Mizu-owned driver channel is
quiescent and its process group or Windows job is empty. Trusted host code
checks these facts under the ledger lock, not from model assertions.
"""
from __future__ import annotations

import contextlib
import shutil
import threading
from dataclasses import dataclass, field
from pathlib import Path

from . import platform
from .admission import admission, role_exclusion
from .config import ASYNC_CHILD
from .delegation_jobs import DelegationJobs, MAX_RESULT_BYTES, _directory_identity
from .engine_admission import fresh_directory
from .engine_collaboration import (child_identity, child_reply, child_start,
                                   deliver_children, observe_child)
from .errors import Denied
from .fs import canonical, digest, loads_finite


@dataclass
class _Child:
    job_id: str
    token: str
    run_id: str
    run_dir: Path
    task: str
    store: DelegationJobs
    directory: dict = field(init=False)
    done: threading.Event = field(default_factory=threading.Event)
    context: object | None = None
    guard: contextlib.ExitStack = field(init=False)

    def __post_init__(self):
        # Compare against creation, not two observations made at teardown.
        self.directory = _directory_identity(str(self.run_dir))

    def proof(self):
        """Check native teardown evidence; never accept caller assertions."""
        channels = tuple(getattr(self.context, "_driver_channels", ()) or ())
        return {
            'thread_done': self.done.is_set(),
            'drivers_quiescent': all(channel.quiescent is True for channel in channels),
            'process_groups_absent': all(platform.process_group_absent(channel.process) for channel in channels),
            'directory': self.directory,
        }


def _clear_gate(parent, job_id: str) -> None:
    with parent.mutex:
        if (parent._reservation_view is not None
                and parent._reservation_view.get('id') == job_id):
            parent._reservation_view = None


def start(engine, parent, parent_run: str, role_name: str, task: str, snap: dict) -> dict:
    """Reserve, claim and launch one in-process child; return its durable id."""

    # Serialize lookup and reservation on the admitted owner. The ledger is
    # the only retry authority, even if the original process is still alive.
    with parent.mutex, contextlib.ExitStack() as guard:
        owner = ASYNC_CHILD.owner(engine.config, parent.project, parent.role.name, parent.role).name
        key = digest(canonical([role_name, task, snap['id']]))[:32]
        delivery = DelegationJobs.child_delivery(parent.project.root, owner, start_key=[parent_run, key])
        if delivery is not None:
            return _deliver(parent, delivery)
        if parent_run != parent.run_dir.name:
            raise Denied('Delegation start is outside the admitted parent run')
        # The caller can keep inferring. Acquire a separate slot without
        # waiting behind it or spending the workspace start on contention.
        target = ASYNC_CHILD.checked(engine.config.roles, role_name)
        guard.enter_context(admission(engine.config, [role_exclusion(parent.project.root, target.name)],
                                      stop=parent.stop, check=lambda: engine._check_admission(parent.project)))
        store, reservation = engine._reserve_delegation(parent, key, {
            'role': role_name, 'task': task, 'profile': None, 'source_snapshot': snap['id']})

        job_id = reservation['id']
        run_id = reservation['run_id']
        # On uncertain creation leave the reservation held, never abort-clean.
        run_dir = fresh_directory(parent.project, run_id)
        child = _Child(job_id, reservation['token'], run_id, run_dir, task, store)
        request = reservation['request']
        identity = child_identity(parent, run_dir, request['role'], request['profile'], request['source_snapshot'])
        child.guard = guard.pop_all()
    admitted = False
    try:
        fresh, role = engine._resolve_delegation_request(parent.project, owner, request)
        child_start(parent, run_dir, identity, live=True)
        store.runner_claim_inprocess(job_id, child.token,
                                     authority_digest=fresh['authority_digest'], run_id=run_id)
        # Thread.start can raise after creating the thread. Until it returns
        # successfully the thread has no authority to touch the workspace.
        launch = threading.Lock()

        def execute():
            with launch:
                if not admitted:
                    return
            with engine.config.runtime_policy():
                _run(engine, parent, child, role, snap, identity)

        with launch:
            try:
                threading.Thread(target=execute, name='mizu-delegation-' + run_id, daemon=True).start()
            except (OSError, RuntimeError) as exc:
                raise Denied('Delegation child thread did not start') from exc
            admitted = True
    except BaseException as exc:
        if not admitted:
            child.guard.close()
            child.done.set()
            record = child_reply({**identity, 'status': 'interrupted', 'error': str(exc)})
            # Only a committed handback permits removing the unlaunched run.
            _seal(parent, child, record, 'failed')
            _clear_gate(parent, job_id)
            shutil.rmtree(run_dir, ignore_errors=True)
        raise
    return {'id': job_id, 'status': 'running', 'reserved': True, 'run': run_id}


def _bounded_result(record: dict) -> tuple[dict, str]:
    """Keep the exact child record when it fits; a bounded refusal when not."""
    raw = canonical(record)
    if len(raw) <= MAX_RESULT_BYTES:
        return record, raw.decode('utf-8')
    bounded = {key: str(record.get(key, ''))[:64]
               for key in ('role', 'run', 'snapshot') if key in record}
    bounded.update(status='bounded', error='Delegation result exceeded handback bound')
    return bounded, canonical(bounded).decode('utf-8')


def _seal(parent, child: _Child, record: dict, outcome: str) -> None:
    record, result = _bounded_result(record)
    child.store.runner_finished(child.job_id, child.token, outcome, inprocess_run=child.run_id)
    child.store.runner_quiescent_inprocess(child.job_id, child.token, result,
                                           run_id=child.run_id, probe=child.proof)
    observe_child(parent, record, job_id=child.job_id)


def _run(engine, parent, child: _Child, role, snap: dict, identity: dict) -> None:
    try:
        def capture(ctx):
            child.context = ctx
        with child.guard:
            reply = engine._run_child(
                parent, role, child.task, snap, child.run_dir, ASYNC_CHILD,
                context_sink=capture, identity=identity)
            # A link failure affects delivery, not the execution outcome.
            outcome = 'failed' if 'error' in reply else 'succeeded'
            record, = deliver_children(parent, child.task, [reply])
    except BaseException as exc:
        outcome = 'failed'
        record = child_reply({**identity, 'status': 'interrupted', 'error': str(exc)})
    finally:
        child.done.set()
    # Drivers and _run_child own teardown under role exclusion. After
    # release only inspect their quiescence; never clean up a later run.
    # A missing proof leaves the reservation held; join stays pending.
    with contextlib.suppress(Denied):
        _seal(parent, child, record, outcome)


def join(context, job_id: str) -> dict:
    """Return the exact terminal child record, or a typed pending status."""
    with context.mutex:
        owner = ASYNC_CHILD.owner(context.config, context.project, context.role.name, context.role)
        return _deliver(context, DelegationJobs.child_delivery(context.project.root, owner.name, job_id=job_id))


def _deliver(context, delivery):
    from .errors import Busy

    job_id = delivery['id']
    if 'result' in delivery:
        result = loads_finite(delivery['result'].encode('utf-8'))
        _clear_gate(context, job_id)
        return result
    if context._reservation_view is not None and context._reservation_view.get('id') != job_id:
        raise Busy('Another delegation reservation is active')
    context._reservation_view = delivery['gate']
    return {'id': job_id, 'status': delivery['gate']['status'], 'reserved': True,
            'result_available': False, 'run': delivery['run']}
