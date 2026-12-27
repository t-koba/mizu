from __future__ import annotations
import contextlib
import io
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import tomllib
import unittest
import weakref
from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
_default_config = None
_default_config_temporary = None
_fixture_projects: dict[Path, weakref.WeakSet] = {}


def default_config_tree() -> Path:
    """Create the real default configuration tree once for this test process."""
    global _default_config, _default_config_temporary
    if _default_config is None:
        _default_config_temporary = tempfile.TemporaryDirectory(prefix="mizu-test-config-")
        _default_config = Path(_default_config_temporary.name) / "config" / "config.toml"
        configure(_default_config, None)
    return _default_config.parent
sys.path.insert(0, str(ROOT / "src"))
from mizu.cli import configure
from mizu.errors import Denied
from mizu.config import FINISH_OUTCOMES, load
from mizu.fs import canonical, mkdir
from mizu.process import run
from mizu.project import initialize
from mizu.runtime import Context
from mizu.protocol import DEFINITIONS, finish_definition
from mizu_development import project_config

TOOL_DEFINITIONS = {**DEFINITIONS, **project_config.tool_definitions(), "finish": finish_definition(FINISH_OUTCOMES)}


def pause_rules(after=3, scope="project", **options):
    """One declared pause reaction rule for tests."""
    action = {"kind": "pause", "scope": scope, "seconds": 300, **options}
    return ({"name": "brake", "fact": "consecutive_failures",
             "at_least": after, "action": action},)


def external_wait(project):
    """An unresolved dependency held by another role, outside the worker ready set."""
    import uuid
    store = project.work_items
    other = store.create(idempotency_key=uuid.uuid4().hex, title="External",
                         actor="maintainer")["record"]["work_item"]
    store.transition(other["id"], expected_rev=1, status="blocked", actor="maintainer",
                     wait={"kind": "code_change"})
    return {"kind": "object_resolved", "subject": {"type": "work_item", "id": other["id"]}}


def deadline_wait(stop, root, baseline, deadline, poll=None, config_file=None,
                  config_files=(), fallback_poll=None, **_watched):
    """Stand-in for daemon_wake.wait that sleeps once to the deadline.

    Timing tests drive a fake clock through ``stop.wait`` and assert exact
    delays. This keeps that contract while the detector's finer-grained polling
    is covered in test_daemon_wake.py.
    """
    now = time.monotonic()
    stop.wait(max(0.0, deadline - now) if deadline is not None else 0.1)
    return "stop" if stop.is_set() else "deadline"


def write_fixture_json(path: Path, value: object) -> None:
    """Write an exclusive JSON fixture without exercising production durability."""
    with path.open("xb") as stream:
        stream.write(canonical(value))


def capture_main(main, argv, *, stdin=None):
    """Run a CLI entry point with UTF-8 pipes and its restrictive umask."""
    original_stdin = sys.stdin
    incoming = (io.TextIOWrapper(io.BytesIO(stdin.encode("utf-8")), encoding="utf-8")
                if stdin is not None else None)
    if incoming is not None:
        sys.stdin = incoming
    try:
        with contextlib.ExitStack() as cleanup:
            # Match the process CLI's restrictive umask without leaking it to
            # the rest of the test runner.
            with contextlib.suppress(OSError, AttributeError, NotImplementedError):
                cleanup.callback(os.umask, os.umask(0o077))
            with (io.TextIOWrapper(io.BytesIO(), encoding="utf-8", newline="\n", write_through=True) as stdout,
                  io.TextIOWrapper(io.BytesIO(), encoding="utf-8", newline="\n", write_through=True) as stderr,
                  contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr)):
                code = main(argv)
                return subprocess.CompletedProcess(
                    argv, code, stdout.buffer.getvalue().decode("utf-8"),
                    stderr.buffer.getvalue().decode("utf-8"))
    finally:
        sys.stdin = original_stdin
        if incoming is not None:
            incoming.close()


def with_vcs_wait_driver(config, *, updates=None, command=("configured-adapter",),
                         timeout=15, max_bytes=524288):
    """Bind receipt-backed VCS polling to one declared host-only action driver."""
    from dataclasses import replace
    from mizu.kernel import Driver

    name = "vcs_wait"
    drivers = dict(config.drivers)
    drivers[name] = Driver(name, tuple(command), timeout, max_bytes, None, 0)
    settings = {**config.vcs, **(updates or {}), "wait_driver": name}
    return replace(config, vcs=settings, drivers=drivers)


def fill_history(store, template, stop):
    """Populate disposable middle revisions without flushing each journal write."""
    from unittest.mock import patch

    previous = template["status"]
    with patch.object(os, "fsync", lambda fd: None):
        for rev in range(template["rev"] + 1, stop):
            status = "open" if previous == "doing" else "doing"
            event = {**template, "rev": rev, "status": status,
                     "holder": "worker" if status == "doing" else None,
                     "transition": {"from": previous, "to": status}}
            store._append_history(template["id"], rev, event)
            previous = status
    forget_work_view(store.root)


def forget_ledger(root: Path) -> None:
    """Drop the derived record index after a fixture edits records directly.

    Close fixture-owned SQLite writers first: Windows does not allow the test
    to unlink their database while a cached connection still holds it open.
    """
    root = Path(root).absolute()
    for project in tuple(_fixture_projects.get(root, ())):
        project.ledger.close()
    from mizu.ledger import NAME
    for suffix in ("", "-wal", "-shm"):
        (root / (NAME + suffix)).unlink(missing_ok=True)


def _close_fixture_projects(root: Path) -> None:
    for project in tuple(_fixture_projects.pop(Path(root).absolute(), ())):
        project.close()


def forget_work_view(root: Path) -> None:
    """Drop derived work views after a fixture edits work history directly.

    Product writes keep them current; history written or changed outside them
    is only seen after a rebuild, which validates every chain again.
    """
    from mizu_development import work_current_view

    for name in work_current_view.DERIVED_FILES:
        try:
            (Path(root) / name).unlink(missing_ok=True)
        except OSError:
            pass


def history_fingerprint(project):
    """Include queue metadata and raw envelopes, not just decoded record values."""
    from mizu.fs import digest
    from mizu_development.work_history import HISTORY_QUEUE
    root = project.root / "queues" / HISTORY_QUEUE
    return {path.relative_to(root): digest(path.read_bytes())
            for path in root.rglob("*") if path.is_file()}


def extend_history(store, item, template):
    """Alternate open/doing until one revision below exhaustion, then reindex."""
    from mizu_development.work_history import MAX_REVISIONS
    previous = template["status"]
    for rev in range(template["rev"] + 1, MAX_REVISIONS):
        status = "open" if previous == "doing" else "doing"
        store._append_history(item, rev, {**template, "rev": rev, "status": status,
                              "holder": "worker" if status == "doing" else None,
                              "transition": {"from": previous, "to": status}})
        previous = status
    forget_work_view(store.root)


def history_record(project, item_id, ordinal):
    """Read an immutable slot without replay or recovery (seed 1, retirement 257)."""
    return project.work_items._history_record(item_id, ordinal)


def history_message_path(project, item_id, ordinal):
    """Resolve a real message through its queue pointer, even after body damage."""
    from mizu.kernel import QueueStore
    from mizu_development.work_history import HISTORY_QUEUE, history_id
    store = QueueStore(project.root, project.work_items.queues)
    pointer = store._id_pointer(history_id(item_id, ordinal))
    if not pointer or pointer["queue"] != HISTORY_QUEUE:
        raise AssertionError(f"no history message for {item_id} ordinal {ordinal}")
    return project.root / "queues" / HISTORY_QUEUE / "messages" / f'{pointer["seq"]:020d}.json'


def history_message(project, item_id, ordinal):
    return json.loads(history_message_path(project, item_id, ordinal).read_bytes())


def history_ordinals(project, item_id):
    from mizu_development.work_history import history_inventory
    return sorted(history_inventory(project.root, project.work_items.queues).get(item_id, {}))


def corrupt_history_body(project, item_id, ordinal, mutate):
    """Edit a retained message outside the writers and force an index rebuild."""
    path = history_message_path(project, item_id, ordinal)
    message = json.loads(path.read_bytes())
    message["body"] = mutate(message["body"])
    path.write_bytes(canonical(message))
    forget_work_view(project.root)
    return path


def corrupt_history_record(project, item_id, ordinal, mutate=None, *, raw=None, record=None):
    """Mutate the stored event (before wait expansion), or substitute raw JSON."""
    from mizu_development.work_history import HISTORY_QUEUE, _decode_history
    from mizu_development import history_fields

    def replace(body):
        if raw is not None:
            return {**body, "record": raw}
        value = mutate(_decode_history(body)) if mutate is not None else record
        fields = project.work_items.queues[HISTORY_QUEUE].fields
        stripped, values = history_fields.split(value, fields) if isinstance(value, dict) else (value, {})
        return {"item": body["item"], "ordinal": body["ordinal"], "record": canonical(stripped).decode(), **values}
    return corrupt_history_body(project, item_id, ordinal, replace)


def remove_history_message(project, item_id, ordinal):
    path = history_message_path(project, item_id, ordinal)
    path.unlink()
    forget_work_view(project.root)
    return path


def history_write_json(path, value, **kwargs):
    """Write a record outside the product's writers, as an older release or an edit would.

    The project's derived index is dropped so the next read rebuilds it from
    the files and validates them again.
    """
    from mizu.fs import write_json
    from mizu.ledger import NAME
    write_json(path, value, **kwargs)
    for ancestor in Path(path).parents:
        if (ancestor / NAME).exists():
            forget_ledger(ancestor)
        forget_work_view(ancestor)


def without_blocked_age(value):
    """Copy a projection without its intentionally per-read age samples."""
    if isinstance(value, dict):
        return {key: without_blocked_age(item) for key, item in value.items()
                if key != "blocked_age_seconds"}
    if isinstance(value, list):
        return [without_blocked_age(item) for item in value]
    return value


def host_child_cost() -> float:
    """Return this host's measured cost of starting and reaping a child.

    The deadline tests check promptness: the call must end because the
    configured bound ended it, not because the wall clock ran out. A fixed
    number of seconds cannot say that on an unknown host, so the test
    measures what this host spends on a trivial child of the same
    interpreter and scales its bound with that measurement.
    """
    started = time.monotonic()
    run([sys.executable, "-c", "pass"], timeout=60, maximum=1024)
    return time.monotonic() - started


def bind_delegation_fixture(store, authority_digest='b' * 64):
    """Bind fake resources for gate tests; NOT process/OCI cleanup evidence."""
    if not hasattr(os, 'getuid'):
        raise unittest.SkipTest('User-manager binding fixture requires a POSIX uid')
    reservation = store.reservation()
    directory = (store.root.parent / reservation['run_id']).resolve()
    directory.mkdir(exist_ok=True)
    from mizu.delegation_jobs import user_cgroup
    unit = 'mizu-delegation-' + reservation['run_id'] + '.service'
    binding = store.runner_bind(reservation['id'], reservation['token'], str(directory),
                                {'unit': unit, 'cgroup': user_cgroup(unit)}, [],
                                authority_digest=authority_digest)
    return {'binding': binding, 'scope_clean': True, 'containers_absent': []}


def seed_terminal_delegation_fixture(store, job_id, token, result):
    """Seed terminal ledger state, NOT a supported handback or cleanup proof.

    Only tests use this to exercise terminal reads, retention and access gates;
    the bound runner_quiescent must still refuse even fabricated positive
    evidence (the prepared handback settles through the product instead). For a
    fenced prepared recovery (recovering intent, cancel-requested, no execution)
    the TEST seed records a failed outcome; for post-execution it retains the
    reported execution outcome. The TEST seed is explicit test-only state, never
    product handback evidence.
    """
    from mizu.delegation_jobs import MAX_RESULT_BYTES, _text
    _text(result, MAX_RESULT_BYTES)
    with store._locked():
        state = store._load()
        job = store._runner(state, job_id, token)
        if job['execution'] is None:
            intent = job['intent']
            assert intent is not None and intent['recovering'] and intent['id'] is not None
            assert not intent['claimed'] and job['status'] == 'cancel-requested'
            outcome = 'failed'
        else:
            outcome = job['execution']
        store._terminal(state, job, result, outcome)
        store._save(state)


HOLDER_ATTESTATION = "holder_attestation_v1"
VERIFIED_SNAPSHOT = "verified_snapshot_v1"


def completion_table():
    return tomllib.loads((ROOT / "config/config.example.toml").read_text(encoding="utf-8"))["completion_evidence"]


def work_store_project(root, queues, *, snapshots=None, vcs=None,
                       completion_evidence=None, publication_evidence=None,
                       record_kinds=None, ci_requests=None, ledger=None):
    """Minimal project namespace for standalone queue work-store fixtures."""
    from types import SimpleNamespace
    from mizu_development.driver_config import EvidenceBounds
    from mizu_development.completion import CompletionEvidence
    config = SimpleNamespace(
        queues=queues, roles={}, vcs=vcs or {},
        completion_evidence=CompletionEvidence() if completion_evidence is None else completion_evidence,
        publication_evidence=EvidenceBounds() if publication_evidence is None else publication_evidence,
        record_kinds=record_kinds or {}, ci_requests=ci_requests)
    return SimpleNamespace(root=Path(root), snapshots=snapshots, config=config,
                           ledger=ledger, settings={}, roles=(),
                           effective_verification_projection=None)


def bind_delivery(project, item_id, snapshot_id, *, expected_rev=1):
    """Record the two explicit lifecycle revisions needed by completion fixtures."""
    store = project.work_items
    if expected_rev == 1:
        store.transition(item_id, expected_rev=1, status="doing", actor="worker")
        expected_rev = 2
    return store.transition(item_id, expected_rev=expected_rev, status="doing", actor="worker",
                            snapshot_id=snapshot_id)


def set_project_target(fixture, target):
    """Change trusted fixture metadata and reopen the project."""
    path = fixture.project.root / "project.toml"
    text = path.read_text().split("\n[vcs.lineage_target]\n")[0]
    if target is not None:
        text += "\n[vcs.lineage_target]\n" + "".join(
            f"{key} = {json.dumps(value)}\n" for key, value in target.items())
    path.write_text(text)
    fixture.replace_project(fixture.config)


def ci_binding(identity, publication):
    """Ledger and wire IDs for a newly dispatched CI action."""
    return {"request_id": identity, "publication_id": publication}


class Fixture(unittest.TestCase):
    def storage(self, *paths):
        from mizu.kernel import parse_persistent
        return parse_persistent({"artifacts": {
            "paths": list(paths), "identity_from": ["execution"],
            "mounts": [{"mode": "rw", "when": {"kind": kind}} for kind in ("verify", "experiment")]}})

    def directory_link(self, path, target):
        if os.name == 'nt':
            result = subprocess.run(['cmd', '/c', 'mklink', '/J', str(path), str(target)],
                                    capture_output=True, timeout=10)
            self.assertEqual(result.returncode, 0, 'Junction creation failed')
        else:
            path.symlink_to(target, target_is_directory=True)

    @property
    def project(self):
        return self._project

    @project.setter
    def project(self, project):
        self._project = project
        if getattr(project, "ledger", None) is not None:
            root = Path(project.root).absolute()
            _fixture_projects.setdefault(root, weakref.WeakSet()).add(project)
            if root not in self._fixture_cleanup_roots:
                self._fixture_cleanup_roots.add(root)
                self.addCleanup(_close_fixture_projects, root)

    def replace_project(self, config):
        """Close the current owner and register its reopened fixture Project."""
        from mizu.project import Project

        name = self.project.name
        self.project.close()
        self.project = Project(config, name)
        return self.project

    def enable_ci_polling(self, **settings):
        self.config = self.project.config = with_vcs_wait_driver(
            self.config, updates={"poll_enabled": True, "command": ["adapter"], **settings})
        self.project.work_items.vcs = self.config.vcs

    def ci_wait_receipt(self):
        from mizu.distribution import public_source_identity
        from mizu_development.publication import Publication

        self.enable_ci_polling()
        publication = Publication(self.project.root, "a" * 40, "c" * 64, "published", "push",
                                  projection=public_source_identity({}))
        intent, _ = publication.prepare("approval", "run")
        publication.mark_dispatch()
        return publication.complete(intent, "b" * 40)

    author_roles = ()

    def author_notices(self, role="worker"):
        page = self.project.kernel_queues.pending(f"author_{role}", f"role:{role}")
        return [row["body"] for row in page["messages"]]

    def extend_config(self, text):
        """Add test-specific policy before the project is initialized."""
        return text

    def setUp(self):
        self._fixture_cleanup_roots = set()
        self.temporary = tempfile.TemporaryDirectory(prefix="mizu-test-")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.file = self.root / "config/config.toml"
        shutil.copytree(default_config_tree(), self.file.parent)
        text = self.file.read_text().replace('data_dir = "~/.local/state/mizu"', 'data_dir = ' + json.dumps(str(self.root / "data")))
        text = text.replace('provider = ""', 'provider = "test-provider"').replace('model = ""', 'model = "test-model"')
        text = text.replace('\ndaily_requests = 0', '\ndaily_requests = 100').replace('free_disk_mb = 1024', 'free_disk_mb = 0')
        text = text.replace('image = ""', 'image = "sha256:' + 'a' * 64 + '"')
        if self.author_roles:
            fragment = Path(__file__).resolve().parents[1] / "examples/development/author_queue.toml"
            routes, queue = fragment.read_text().split("[queues.author_worker]")
            text += "\n" + routes
            for name in self.author_roles[1:]:
                text += f'{name} = "author_{name}"\n'
            for name in self.author_roles:
                text += ("[queues.author_worker]" + queue).replace("worker", name)
        self.file.write_text(self.extend_config(text))
        self.config = load(self.file)
        source = self.root / "source"
        source.mkdir()
        # Byte-exact fixture: text-mode writes would translate LF to CRLF on
        # Windows, breaking exact snapshot/export assertions on every host.
        (source / "app.py").write_bytes(b"VALUE = 2\n")
        self.goal = self.root / "GOAL.md"
        self.goal.write_text("Preserve correctness. Improve only with evidence.\n")
        self.project = initialize(self.config, "sample", source, self.goal,
                                  ["worker", "searcher", "reviewer", "reporter", "consult"], ["python3 -m unittest"])
        self.project.set_control(armed=True, paused=False, wake_generation="test-wake")

    def _check_publication_replacement(self, kind, operation):
        """Exercise the shared staging guard through a fixture's publication path."""
        import threading
        from concurrent.futures import ThreadPoolExecutor
        from unittest.mock import patch
        from mizu import snapshot as snapshot_module

        data = self.config.data
        staging = data / 'staging/projects'
        original = snapshot_module.Snapshots.publish
        # Attack the stage, both staging ancestors, and the destination after
        # writes finish; test both normal rejection and a later publication error.
        for subject in ('stage', 'staging', 'staging-ancestor', 'destination'):
            for fail in (False, True):
                with self.subTest(subject=subject, kind=kind, fail=fail):
                    paused, release = threading.Event(), threading.Event()
                    stages = []

                    def publish(store, snapshot):
                        original(store, snapshot)
                        stages.append(store.root)
                        paused.set()
                        if not release.wait(10):
                            raise AssertionError('Publication was not released')
                        if fail:
                            raise Denied('Injected failure after stage replacement')

                    with patch.object(snapshot_module.Snapshots, 'publish', publish), \
                         ThreadPoolExecutor(max_workers=1) as pool:
                        future = pool.submit(operation)
                        target = saved = stage = None
                        try:
                            self.assertTrue(paused.wait(5), 'Publication did not pause')
                            stage = stages[0]
                            target = {'stage': stage, 'staging': staging,
                                      'staging-ancestor': staging.parent,
                                      'destination': data / 'projects'}[subject]
                            saved = self.root / 'original-directory'
                            target.replace(saved)
                            if kind == 'symlink':
                                target.symlink_to(saved, target_is_directory=True)
                            else:
                                # A complete, plausible replacement must not publish.
                                shutil.copytree(saved, target)
                            (target / 'replacement-marker').write_text('untouched')
                            with patch.object(os, 'rename') as rename, \
                                 patch.object(shutil, 'rmtree', wraps=shutil.rmtree) as remove:
                                release.set()
                                with self.assertRaises(Denied):
                                    future.result(timeout=5)
                                rename.assert_not_called()
                                remove.assert_not_called()
                            self.assertFalse((data / 'projects/replaced').exists())
                            self.assertEqual((target / 'replacement-marker').read_text(), 'untouched')
                            self.assertTrue(saved.is_dir())
                        finally:
                            release.set()
                            # Join before restoring fixture identities on assertion failure.
                            try:
                                future.result(timeout=5)
                            except Denied:
                                pass
                            if saved is not None and saved.exists():
                                if target.is_symlink():
                                    target.unlink()
                                else:
                                    shutil.rmtree(target)
                                saved.replace(target)
                            if stage is not None and stage.exists():
                                shutil.rmtree(stage)

    def context(self, name="worker", *, reservation_view=None, spend_from=None):
        import uuid
        run = self.project.root / "runs" / uuid.uuid4().hex
        mkdir(run)
        role = self.config.roles[name]
        snap = self.project.snapshots.get()
        workspace = self.project.workspace
        if role.workspace != "write":
            workspace = run / "input"
            self.project.snapshots.materialize(snap, workspace)
        from mizu import input_history
        context = Context(self.config, self.project, role, run, snap, workspace,
                          reservation_view=reservation_view, spend_from=spend_from)
        self.addCleanup(input_history.close_context, context)
        return context

    def child_caller_config(self, config, *grants):
        import dataclasses
        reporter = config.roles["reporter"]
        caller = dataclasses.replace(reporter, capabilities=tuple(dict.fromkeys((*reporter.capabilities, *grants))))
        return dataclasses.replace(config, roles={**config.roles, "reporter": caller})

    def admitted_call(self, engine, operation, args):
        """Exercise a child API from an Engine.run caller, never forge a lease.

        A separate fake parent driver keeps child-driver observations intact;
        the read-only reporter caller does not publish or skip unchanged code.
        """
        from mizu.runtime import Engine
        response = None
        def work(ctx, *_):
            nonlocal response
            response = engine.request_child(ctx, operation, args)
        from unittest.mock import patch
        with patch.object(engine, "config", self.child_caller_config(engine.config, operation)):
            Engine(engine.config, driver=ScriptDriver(work), stop=engine.stop).run(
                self.project, "reporter")
        return response


class CitationFixture(Fixture):
    def extend_config(self, text):
        return super().extend_config(text) + """
[queues.work]
write = ["host"]
read = ["host"]
remove = ["host"]
retain_days = 0
snapshot_refs = ["snapshot", "delivery.snapshot_id"]
receipt_refs = ["wait.publication_id?", "kind=wait:body.publication_id?"]
[queues.work.schema]
kind = {type="string", required=true, values=["transition", "item", "completion", "wait"]}
wait = {type="string", max=256}
body = {type="string", max=256}
snapshot = {type="digest"}
delivery = {type="string", max=256}
"""


class ScriptDriver:
    #: Test double: executes no commands, so Engine skips host sandbox checks.
    requires_sandbox = False

    def __init__(self, callback=None):
        self.callback = callback
        self.calls = []

    def execute(self, context, prompt, *, profile=None):
        self.calls.append((context, prompt, profile))
        context.handle("_hello", {})
        context.handle("_budget", {"sequence": 1})
        if self.callback:
            self.callback(context, prompt, profile)
        if context.finished is None:
            try:
                seal = {"summary": "One observed result"}
                if context.role.finish_outcomes:
                    seal.update(outcome="wait", wait_seconds=1800, state="Next step is explicit.")
                context.handle("finish", seal)
            except Denied as exc:
                # Only the explicit refusal naming the reached-bound wrap-up
                # is expected here. A bound does not excuse a different
                # product refusal (for example a missing state or an
                # unrepresentable workspace); the double must fail loudly.
                if context.bound_hit is None or str(exc) != context._bound_message():
                    raise
        if not context.operations_stopped.is_set():
            for attempt, sequence in tuple(context.request_deadlines):
                if attempt == context.execution_attempt:
                    context.handle("_request_done", {"sequence": sequence})
        return {"requests": context.request_count, "profile": profile or context.role.profile,
                "usage_observations": []}


def delivered_ack_tokens(prompt):
    """Fake roles handle supported token rows, never CI waits or job/status data."""
    data = json.loads(prompt)
    return [row["ack_token"]
            for source in ("wait_events",)
            for row in data.get(source, []) if "ack_token" in row]


def finish_with_event_acks(context, prompt, profile=None):
    """Test role explicitly handles the events in its delivered prompt."""
    context.handle("finish", {"outcome": "wait", "summary": "Handled delivered events",
                              "state": "Next step is explicit.",
                              "next_step": "Continue the remaining work",
                              "ack_events": delivered_ack_tokens(prompt)})
