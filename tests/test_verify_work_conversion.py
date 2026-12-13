"""Stage-3 pre-cutover gate: the declared queue must reproduce the store.

The integration test uses the real Fixture, public CLI, work-item store and
converted chains; only explicit smoke activation writes an ownership marker. Pure tests inject malformed
inventory, page bounds and changed queue bodies without the CLI.
"""
import contextlib
import datetime as dt
import hashlib
import importlib.util
import io
import json
import os
import sqlite3
import stat
import subprocess
import sys
import tomllib
import unittest
from pathlib import Path
from unittest.mock import call, patch

import support  # noqa: F401  (puts src on the path)
from support import DevelopmentWorkFixture, bind_delivery, configure, write_fixture_json
from mizu import smoke_retention, storage
from mizu.config import load
from mizu.errors import Busy, ConfigError, Denied, LimitExceeded
from mizu.fs import canonical, lock
from mizu.kernel import invoke
from mizu.kernel.queue_query import query_queue
from mizu.project import Project, initialize
from mizu.work_items import MAX_REVISIONS

ROOT = Path(__file__).resolve().parents[1]
GATE_SCRIPT = ROOT / "examples" / "development" / "verify_work_conversion.py"
CONVERT_SCRIPT = GATE_SCRIPT.with_name("convert_work.py")
VIEW_SCRIPT = GATE_SCRIPT.with_name("work_view.py")
SCHEMA = tomllib.loads(
    (ROOT / "examples" / "development" / "queues.toml").read_text(encoding="utf-8")
)["queues"]["work"]["schema"]
ITEM_A = "wi_" + "a" * 32
ITEM_B = "wi_" + "b" * 32
CATALOG_QUEUES = ("work_catalog", "work_catalog_activations",
                  "work_catalog_activation_aborts", "work_catalog_retirements")


def load_gate():
    directory = str(GATE_SCRIPT.parent)
    added = directory not in sys.path
    if added:
        sys.path.insert(0, directory)
    try:
        spec = importlib.util.spec_from_file_location("verify_work_conversion", GATE_SCRIPT)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module
    finally:
        if added:
            sys.path.remove(directory)


GATE = load_gate()
CONVERTER = sys.modules["convert_work"]
CATALOG = sys.modules["work_catalog"]


def row(kind, item, rev, seq, *, refs=None, **fields):
    body = {"kind": kind, "item": item, "rev": rev, "title": "Title", "status": "open",
            **fields}
    links = ([] if kind == "item" else [f"{seq - 1:032x}"] if seq > 1 else [])
    return {"seq": seq, "id": f"{seq:032x}", "body": body,
            "refs": links if refs is None else refs, "queue": "work"}


def proof_fields(bundle):
    """Fabricate a proof digest together with its matching canonical bundle."""
    encoded = canonical(bundle).decode("utf-8")
    return {"proof": hashlib.sha256(encoded.encode("utf-8")).hexdigest(),
            "proof_bundle": encoded}


def inventory_page(ids, *, cursor=None, next_cursor=None, overflow=0, total=None):
    return {"items": [{"id": item} for item in ids],
            "total": len(ids) + overflow if total is None else total,
            "cursor": cursor, "next_cursor": next_cursor, "overflow_count": overflow,
            "truncated": overflow > 0, "coverage_complete": True}


class CutoverGate(DevelopmentWorkFixture):
    def setUp(self):
        super().setUp()
        policy = (ROOT / "examples" / "development" / "queues.toml").read_text(
            encoding="utf-8")
        start = policy.index("[queues.work_catalog]")
        end = policy.index("[queues.work_lineage]", start)
        self.file.write_text(self.file.read_text(encoding="utf-8") + "\n\n"
                             + policy[start:end], encoding="utf-8")
        self.config = load(self.file)
        self.project = Project(self.config, "sample")
        self.store = self.project.work_items


    def env(self):
        variables = dict(os.environ)
        variables["MIZU_CONFIG"] = str(self.file)
        variables["PYTHONPATH"] = str(ROOT / "src") + os.pathsep + variables.get("PYTHONPATH", "")
        return variables

    def run_script(self, script, *args):
        return subprocess.run([sys.executable, str(script), *args], capture_output=True,
                              text=True, env=self.env(), check=False)

    def convert_chain(self, item):
        return self.run_script(CONVERT_SCRIPT, "--project-root", str(self.project.root),
                               "--item", item)

    def cli_json(self, *args):
        result = subprocess.run(
            [sys.executable, "-m", "mizu", "--config", str(self.file), *args],
            capture_output=True, text=True, env=self.env(), check=True)
        return json.loads(result.stdout)

    def queue_rows(self):
        page = self.cli_json("queue", "sample", "read", "work", "--host",
                             "--cursor", "0", "--limit", "100")
        return page["messages"]

    def queue_message_fingerprint(self, queue):
        root = self.project.root / "queues" / queue / "messages"
        return {path.relative_to(root).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
                for path in sorted(root.rglob("*.json"))} if root.exists() else {}

    def queue_delivery_fingerprint(self, queue):
        root = self.project.root / "queues" / queue / "delivery"
        return {path.relative_to(root).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
                for path in sorted(root.rglob("*.json"))} if root.exists() else {}

    def write_catalog_candidate(self, item):
        store = self.project.kernel_queues

        def query(args):
            return query_queue(store, args["queue"], "operator", query=args["query"],
                               cursor=args.get("cursor"))

        def message(identifier):
            try:
                return store.message(identifier, "operator")
            except Denied as exc:
                if exc.args != (f"No message {identifier}",):
                    raise
                return None

        request = CATALOG.existing_candidate_write(query, SCHEMA, item,
                                                  message_lookup=message)
        return store.append(request["queue"], request["body"], "role:worker",
                            id=request["id"], refs=request["refs"])

    def make_item(self, key, title, description, *, scope=None, origin=None):
        options = {"scope": scope, "origin": origin}
        record = self.store.create(idempotency_key=key, title=title, actor="worker",
                                   description=description,
                                   **{name: value for name, value in options.items()
                                      if value is not None})
        return record["record"]["work_item"]["id"]

    def make_snapshot(self, run):
        captured = self.project.snapshots.capture_files(self.project.workspace)
        verification = {"passed": True, "code_digest": captured["code_digest"], "run": run}
        snapshot = self.project.snapshots.create(
            captured, goal="Goal", state="State", run=run, outcome="done",
            summary="Snapshot", verification=verification)
        self.project.snapshots.publish(snapshot)
        return snapshot

    def fingerprint(self):
        root = self.project.root / "work-items"
        return {path.relative_to(root).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
                for path in sorted(root.rglob("*")) if path.is_file()}

    def mark(self):
        write_fixture_json(self.project.root / "smoke-ownership.json",
                           {"version": 1, "provider": "catalog"})

    def staged_providers(self):
        self.lock_work_queue()
        self.mark()
        return {"catalog": GATE.smoke_owner_provider(load(self.file))}

    def grant_catalog(self, command=None):
        policy = GATE_SCRIPT.with_name("queues.toml").read_text()
        extra = policy[policy.index("[queues.work_open_requests]"):
                       policy.index("[queues.work_wait_results]")]
        command = command or [sys.executable, "-I", "-S", str(GATE_SCRIPT.with_name("smoke_ownership.py"))]
        with self.file.open("a") as stream:
            stream.write(f"\n{extra}\n[smoke_ownership.catalog]\ncommand = {json.dumps(command)}\n")
        return load(self.file)

    def test_activate_smoke(self):
        root = self.project.root
        marker = root / "smoke-ownership.json"
        args = ["--project-root", str(root), "--activate-smoke", "catalog"]
        pin = "a" * 32
        pair = Path(smoke_retention.publish(self.config.data, pin, {
            "status": "pass", "time": "2035-01-01T00:00:00+00:00", "result": {},
        }, None)["pair"])
        item = self.store.create(idempotency_key="pins", title="Pins", actor="worker",
                                 smoke_refs=[pin])["record"]["work_item"]["id"]
        converted = self.convert_chain(item)
        self.assertEqual(converted.returncode, 0, converted.stderr)
        self.write_catalog_candidate(item)

        def refuse(reason):
            with patch.dict(os.environ, self.env()), contextlib.redirect_stderr(io.StringIO()) as err:
                self.assertEqual(GATE.main(args), 1)
            self.assertIn(reason, err.getvalue())
            self.assertFalse(marker.exists())

        refuse("unconfigured")
        release = self.install_work_action()
        dev = release / "examples/development"
        self.grant_catalog([sys.executable, "-I", "-S", str(dev / "smoke_ownership.py")])
        refuse("unexpected work queue")
        self.lock_work_queue()
        self.project.set_control(paused=True)
        refuse("unarmed")
        self.project.set_control(armed=False)
        with patch.object(smoke_retention, "configured_providers", return_value={
                "catalog": lambda *_: [(item, [], [pin])]}):
            refuse("command ownership mismatch")
        temporary = root / "work-items" / item / ".new-12345678"
        temporary.touch()
        refuse("Unrecovered work-item temporary")
        self.assertTrue(temporary.exists())
        self.store.explain(item)
        for attempt in range(2):
            passed = self.run_script(dev / GATE_SCRIPT.name, *args)
            self.assertEqual(passed.returncode, 0, passed.stderr)
            self.assertEqual(json.loads(passed.stdout), {"smoke_provider": "catalog", "project": "sample",
                                                         "smoke_parity": True, "checked": 1, "pins": 1})
            self.assertEqual(json.loads(marker.read_text()), {"version": 1, "provider": "catalog"})
            if not attempt:
                first = marker.stat()
            else:
                self.assertTrue(os.path.samestat(first, marker.stat()))
        with self.assertRaises(Denied):
            self.store.transition(item, expected_rev=1, status="doing", actor="worker")

        self.project.set_control(armed=True, paused=False)
        self.open_work_driver()
        providers = smoke_retention.configured_providers(self.config)

        def expire():
            moment = dt.datetime(2036, 1, 1, tzinfo=dt.timezone.utc)
            result = smoke_retention.run(self.config.data, apply=True, moment=moment, providers=providers)
            self.assertTrue(result["complete"], result)
            return result

        claim = self.call(action="doing", item=item, expected_rev=1)
        self.assertEqual(claim["status"], "doing")
        self.assertIn(pin, expire()["pinned"])
        self.assertTrue(pair.is_dir())
        self.call(action="dropped", item=item, expected_rev=2, reason="obsolete")
        self.assertEqual(expire()["retired"], [pin])
        self.assertFalse(pair.exists())

    def test_activation_uncertain_commit(self):
        root = self.project.root
        marker = root / "smoke-ownership.json"
        self.grant_catalog()
        self.lock_work_queue()
        self.project.set_control(paused=True, armed=False)
        write = GATE.write_json

        def interrupted(path, value, *, exclusive):
            from mizu.fs import held
            self.assertTrue(exclusive)
            for name in ("control", "work-action", "publication", "records", "queues"):
                self.assertTrue(held(root / "locks" / (name + ".lock")), name)
            write(path, value, exclusive=True)
            raise OSError("uncertain sync")

        def activate():
            return GATE.smoke_parity(root, SCHEMA, 1, activate="catalog")

        with (patch.dict(os.environ, self.env()), patch.object(GATE, "write_json", interrupted),
              patch.object(smoke_retention, "configured_providers", return_value={"catalog": lambda *_: []})):
            with self.assertRaisesRegex(OSError, "uncertain sync"):
                activate()
            self.assertTrue(activate()["smoke_parity"])
            marker.unlink()
            marker.symlink_to("missing")
            with self.assertRaises(Denied):
                activate()
            marker.unlink()
            write_fixture_json(marker, {"version": 1, "provider": "other"})
            with self.assertRaisesRegex(GATE.ConversionError, "conflicting"):
                activate()

    def test_marked_work_acl(self):
        item = self.make_item("open", "Open", "Description")
        config = self.grant_catalog()
        self.mark()
        refused = self.convert_chain(item)
        self.assertIn("after smoke ownership handoff", refused.stderr)
        with self.assertRaises(Denied):
            smoke_retention.run(config.data, providers=smoke_retention.configured_providers(config))
        self.lock_work_queue()
        for actor, flags in (("host", ["--host"]), ("operator", [])):
            with self.assertRaises(subprocess.CalledProcessError) as error:
                self.cli_json("queue", "sample", "write", "work", "--body", '{"kind":"item"}', *flags)
            self.assertIn(f"{actor} may not write to work", error.exception.stderr)
        self.assertEqual(self.queue_rows(), [])

    def test_host_only_grant(self):
        original = self.file.read_text()
        for invalid in ('command = ["relative"]', 'tool = {}', 'observation_queue = "work"',
                        'timeout_seconds = 0', 'max_bytes = 1', 'diagnostic_bytes = true'):
            argv = '' if invalid.startswith('command') else f'command = {json.dumps([sys.executable])}\n'
            self.file.write_text(original + '\n[smoke_ownership.catalog]\n' + argv + invalid)
            with self.subTest(invalid=invalid), self.assertRaises(ConfigError):
                load(self.file)
        self.file.write_text(original)
        self.assertNotIn("catalog", self.grant_catalog().drivers)

    def test_configured_history_budget(self):
        config = self.grant_catalog([sys.executable, "-I", "-S", str(GATE_SCRIPT.with_name("smoke_ownership.py")),
                                     "--pages", "1", "--history-pages", "65"])
        owners = smoke_retention.configured_providers(config)["catalog"]
        self.assertEqual(list(owners(smoke_retention.Metadata(config.data), self.project.root)), [])

    def test_command_refusal_rolls_back_pending(self):
        self.staged_providers()
        script = self.root / "scan.py"
        configured = self.grant_catalog([sys.executable, "-I", "-S", str(script)])
        providers = smoke_retention.configured_providers(configured)
        pair = Path(smoke_retention.publish(configured.data, "a" * 32, {
            "status": "pass", "time": "2000-01-01T00:00:00+00:00", "result": {},
        }, None)["pair"])
        for mutation in ('context.update(project="other")', 'out.update(complete=1)',
                         'out.update(extra=True)', 'owner.update(refs=["bad"])',
                         'owner.update(wait_refs=None)', 'out["owners"].append(owner)'):
            script.write_text('import json, sys\ncontext = json.load(sys.stdin)["context"]\n'
                              'owner = dict(item="live", refs=[], wait_refs=[])\n'
                              'out = dict(context=context, complete=True, owners=[owner])\n'
                              + mutation + '\nprint(json.dumps(out))\n')
            with self.subTest(mutation=mutation), self.assertRaises(Denied):
                smoke_retention.run(configured.data, apply=True, providers=providers)
            self.assertTrue(pair.is_dir())

    def test_backup_refuses_socket_smoke_marker(self):
        self.staged_providers()
        self.project.set_control(paused=True)
        archive = self.root / "socket.tar.gz"
        marker = self.project.root / "smoke-ownership.json"
        lstat = os.lstat

        def socket_mode(path, *args, **kwargs):
            info = lstat(path, *args, **kwargs)
            if path in (marker, str(marker)):
                return os.stat_result((stat.S_IFSOCK, *info[1:]))
            return info

        with (patch.object(Path, "lstat", socket_mode), patch.object(os, "lstat", socket_mode),
              self.assertRaisesRegex(Denied, "invalid smoke ownership file")):
            storage.backup(self.project, archive)
        self.assertFalse(archive.exists())

    def test_marked_backup_refuses_native_restore_without_refs(self):
        self.staged_providers()
        self.project.set_control(paused=True)
        archive = self.root / "marked.tar.gz"
        storage.backup(self.project, archive)
        with self.assertRaisesRegex(Denied, "Unavailable smoke ownership provider"):
            storage.restore(self.grant_catalog(), "restored", archive)

    def test_marked_restore(self):
        pin = "a" * 32
        pair = Path(smoke_retention.publish(self.config.data, pin, {
            "status": "pass", "time": "2000-01-01T00:00:00+00:00", "result": {},
        }, None)["pair"])
        item = self.store.create(idempotency_key="pin", title="Pin", actor="worker",
                                 smoke_refs=[pin])["record"]["work_item"]["id"]
        converted = self.convert_chain(item)
        self.assertEqual(converted.returncode, 0, converted.stderr)
        self.write_catalog_candidate(item)
        self.store.transition(item, expected_rev=1, status="doing", actor="worker", smoke_refs=[])
        self.project.set_control(paused=True)
        config = self.grant_catalog()
        archive = self.root / "marked.tar.gz"

        def preflight():
            return storage.preflight_restore_archive(config, archive, smoke_provider="catalog")

        storage.backup(self.project, archive)
        with self.assertRaisesRegex(Denied, "Missing or mismatched smoke ownership marker"):
            preflight()
        archive.unlink()
        write_fixture_json(self.project.root / "smoke-ownership.json", {"version": 1, "provider": "other"})
        storage.backup(self.project, archive)
        with self.assertRaisesRegex(Denied, "Missing or mismatched smoke ownership marker"):
            preflight()
        archive.unlink()
        (self.project.root / "smoke-ownership.json").unlink()
        self.staged_providers()
        config = load(self.file)
        index = Path("queues/work/query-index.sqlite3")
        (self.project.root / index).write_bytes(b"untrusted")
        storage.backup(self.project, archive)
        with self.assertRaisesRegex(Denied, "Unavailable smoke ownership provider"):
            storage.preflight_restore_archive(self.config, archive, smoke_provider="catalog")
        projects = config.data / "projects"
        self.assertFalse((projects / preflight()["project"]).exists())

        def expire_during_scan(driver, request, **kwargs):
            stage = Path(request["context"]["restore_stage"])
            self.assertFalse((stage / index).exists())
            response = invoke(driver, request, **kwargs)
            with smoke_retention.shared_lock(config.data):
                pair.rename(self.root / "expired")
            return response

        with (patch("mizu.kernel.invoke", expire_during_scan),
              self.assertRaisesRegex(Denied, "not retained")):
            preflight()
        with self.assertRaisesRegex(Denied, "not retained"):
            storage.restore(config, "restored", archive, smoke_provider="catalog")
        restored = projects / "restored"
        self.assertFalse(restored.exists())
        (self.root / "expired").rename(pair)
        result = self.cli_json("restore", "restored", "--archive", str(archive), "--smoke-provider", "catalog")
        self.assertFalse(result["armed"])
        self.assertTrue(result["paused"])
        self.assertTrue((restored / "smoke-ownership.json").exists())

    def test_uncatalogued_queue_pin_blocks_expiry_until_proven_closed(self):
        data, root = self.config.data, self.project.root
        pin = "a" * 32
        pair = Path(smoke_retention.publish(data, pin, {
            "status": "pass", "time": "2035-01-01T00:00:00+00:00", "result": {},
        }, None)["pair"])
        item = self.store.create(idempotency_key="missing", title="Missing", actor="worker",
                                 smoke_refs=[pin])["record"]["work_item"]["id"]

        def sweep(apply):
            return smoke_retention.run(data, providers=providers, apply=apply,
                                       moment=dt.datetime(2036, 1, 1, tzinfo=dt.timezone.utc))

        def append(message):
            self.project.kernel_queues.append("work", message["body"], "host",
                                             id=message["id"], refs=message.get("refs", []))

        with patch.dict(os.environ, self.env()):
            initial = GATE.chain_rows(root, [item], SCHEMA)
            for message in initial:
                append(message)
            # Neither native live enumeration nor catalog discovery sees this pin.
            self.store.transition(item, expected_rev=1, status="dropped", actor="worker",
                                  reason="Finished")
            before = self.queue_delivery_fingerprint("work")
            with self.assertRaisesRegex(GATE.ConversionError, "missing live catalog candidate"):
                GATE.smoke_parity(root, SCHEMA, 1)
            rehearsal = self.file.read_text()
            providers = self.staged_providers()
            for apply in (False, True):
                with self.assertRaisesRegex(Denied, "missing live catalog candidate"):
                    sweep(apply)
                self.assertTrue(pair.is_dir())
            self.assertEqual(before, self.queue_delivery_fingerprint("work"))
            (root / "smoke-ownership.json").unlink()
            self.file.write_text(rehearsal)
            closed = GATE.chain_rows(root, [item], SCHEMA)
            for message in closed[:-1]:
                if message["id"] not in {row["id"] for row in initial}:
                    append(message)
            providers = self.staged_providers()
            with self.assertRaisesRegex(Denied, "unsealed retained work"):
                sweep(True)
            self.assertTrue(pair.is_dir())
            (root / "smoke-ownership.json").unlink()
            self.file.write_text(rehearsal)
            append(closed[-1])
            providers = self.staged_providers()
            self.assertEqual(sweep(True)["retired"], [pin])
            (root / "smoke-ownership.json").unlink()  # Parity checks the pre-handoff layout.
            self.assertEqual(GATE.smoke_parity(root, SCHEMA, 1)["checked"], 0)
            self.assertFalse(pair.exists())

    def test_marker_excludes_native_work_even_when_unreadable(self):
        item = self.make_item("open", "Open", "Description")
        done = self.make_item("done", "Done", "Description")
        snapshot = self.make_snapshot("done-run")
        bind_delivery(self.project, done, snapshot["id"])
        self.store.transition(done, expected_rev=3, status="done", actor="worker",
                              reason="Finished", snapshot_id=snapshot["id"])
        marker = self.project.root / "smoke-ownership.json"
        self.staged_providers()
        before = self.fingerprint()
        self.store.explain(done)
        with self.assertRaisesRegex(Denied, "Smoke ownership marker"):
            self.store.reopen(done, expected_rev=4, actor="worker", reason="Challenge")
        marker.write_text("not JSON")
        with self.assertRaisesRegex(Denied, "Smoke ownership marker"):
            self.make_item("new", "New", "Description")
        marker.unlink()
        marker.symlink_to("missing")
        with self.assertRaisesRegex(Denied, "Smoke ownership marker"):
            self.store.transition(item, expected_rev=1, status="doing", actor="worker")
        self.assertEqual(self.fingerprint(), before)
        temporary = self.project.root / "work-items" / item / ".new-12345678"
        temporary.touch()
        with self.assertRaisesRegex(Denied, "Smoke ownership marker"):
            self.store.explain(item)
        self.assertTrue(temporary.exists())

    def test_staged_catalog_retention(self):
        pins = ["a" * 32, "b" * 32, "e" * 32]
        data = self.config.data
        pairs = [Path(smoke_retention.publish(data, pin, {
            "status": "pass", "time": "2035-01-01T00:00:00+00:00", "result": {},
        }, None)["pair"]) for pin in pins]
        moment = dt.datetime(2036, 1, 1, tzinfo=dt.timezone.utc)

        def sweep(**kwargs):
            return smoke_retention.run(data, providers=providers, moment=moment, **kwargs)

        item = self.store.create(idempotency_key="pins", title="Pins", actor="worker",
                                 smoke_refs=pins[:2])["record"]["work_item"]["id"]
        self.store.transition(item, expected_rev=1, status="blocked", actor="worker",
                              wait={"kind": "code_change", "smoke_refs": pins[1:]})
        converted = self.convert_chain(item)
        self.assertEqual(converted.returncode, 0, converted.stderr)
        self.write_catalog_candidate(item)
        # Release native pins only: neither GC path may fall back to them.
        self.store.transition(item, expected_rev=2, status="doing", actor="worker", smoke_refs=[])
        rehearsal = self.file.read_text()
        providers = self.staged_providers()
        for apply in (False, True):
            with self.assertRaisesRegex(Denied, "Unavailable smoke ownership provider"):
                smoke_retention.run(data, moment=moment, apply=apply)
            self.assertTrue(all(path.is_dir() for path in pairs))

        native = initialize(self.config, "native", self.root / "source", self.goal,
                            ["worker"], ["python3 -m unittest"])
        native_pin = "f" * 32
        native_pair = Path(smoke_retention.publish(data, native_pin, {
            "status": "pass", "time": "2035-01-01T00:00:00+00:00", "result": {},
        }, None)["pair"])
        native.work_items.create(idempotency_key="native", title="Native", actor="worker",
                                 smoke_refs=[native_pin])
        configured = self.grant_catalog()
        self.assertEqual(self.cli_json("smoke-retention")["pinned"], pins + [native_pin])
        result = smoke_retention.maintain_automatic_smoke_retention(Project(configured, "native"))
        self.assertEqual(result["status"], "completed", result)
        for name in ("work-action", "publication", "queues"):
            with lock(self.project.root / "locks" / f"{name}.lock"), self.assertRaises(Busy):
                sweep(apply=True)
        providers = smoke_retention.configured_providers(configured)
        with self.assertRaises(LimitExceeded):
            sweep(apply=True, budgets=smoke_retention.Budgets(refs=4))
        self.assertEqual(sweep(apply=True)["pinned"], pins + [native_pin])
        self.assertTrue(all(path.is_dir() for path in pairs))
        # Rehearse a second handoff from the newer native history while quiesced.
        (self.project.root / "smoke-ownership.json").unlink()
        self.file.write_text(rehearsal)
        converted = self.convert_chain(item)
        self.assertEqual(converted.returncode, 0, converted.stderr)
        self.staged_providers()
        providers = smoke_retention.configured_providers(self.grant_catalog())
        self.assertEqual(sorted(sweep(apply=True)["retired"]), pins)
        self.assertFalse(any(path.exists() for path in pairs))
        self.assertTrue(native_pair.is_dir())

        pair = Path(smoke_retention.publish(data, "c" * 32, {
            "status": "pass", "time": "2035-01-01T00:00:00+00:00", "result": {},
        }, None)["pair"])
        providers = {"catalog": GATE.smoke_owner_provider(configured)}
        seed = "d" * 32
        self.project.kernel_queues.append("work_catalog", {
            "kind": "active", "item": ITEM_B, "seed_event": seed,
        }, "role:worker", id=CATALOG.catalog_id(ITEM_B, seed), refs=[])
        for apply in (False, True):
            with self.assertRaisesRegex(Denied, "incomplete catalog evidence"):
                sweep(apply=apply)
            self.assertTrue(pair.is_dir())

    def test_smoke_parity_requires_complete_live_field_ownership(self):
        args = ["--project-root", str(self.project.root), "--smoke-parity",
                "--pages", "1", "--history-pages", "65"]

        def refuse():
            with patch.dict(os.environ, self.env()), contextlib.redirect_stderr(io.StringIO()) as err:
                self.assertEqual(GATE.main(args), 1)
            return err.getvalue()

        pin = "a" * 32
        smoke_retention.publish(self.config.data, pin, {
            "status": "pass", "time": "2035-01-01T00:00:00+00:00", "result": {},
        }, None)
        item = self.store.create(idempotency_key="pins", title="Pins", actor="worker",
                                 smoke_refs=[pin])["record"]["work_item"]["id"]
        result = self.convert_chain(item)
        self.assertEqual(result.returncode, 0, result.stderr)
        with patch.object(GATE, "read_global_messages", wraps=GATE.read_global_messages) as replay:
            self.assertIn("missing live catalog candidate", refuse())
            self.assertEqual(replay.call_args.args[1], 65)
        self.write_catalog_candidate(item)
        with smoke_retention.retention_apply_lock(self.config.data):
            refuse()
        passed = self.run_script(GATE_SCRIPT, *args)
        self.assertEqual(passed.returncode, 0, passed.stderr)
        self.assertEqual(json.loads(passed.stdout), {
            "project": "sample", "checked": 1, "pins": 1, "smoke_parity": True})
        self.store.transition(item, expected_rev=1, status="blocked", actor="worker",
                              smoke_refs=[], wait={"kind": "code_change", "smoke_refs": [pin]})
        with patch.object(GATE.QueueStore, "_maintain_operations", side_effect=AssertionError):
            self.assertIn("smoke pin ownership mismatch for " + item, refuse())

    def test_catalog_coverage_reproduces_the_mixed_store_view(self):
        opened = self.make_item("gate-open", "Open", "Open description",
                                scope="Open scope", origin="open-origin")
        doing = self.make_item("gate-doing", "Doing", "Doing description")
        self.store.transition(doing, expected_rev=1, status="doing", actor="searcher")
        doing_path = self.project.root / "work-items" / doing / "2.json"
        doing_record = json.loads(doing_path.read_text())
        # The converter recognizes this retained legacy field; the gate must
        # still establish complete index membership and validate the chain.
        doing_record["checks"] = ["gate-check"]
        doing_path.write_bytes(canonical(doing_record))
        wait = {"kind": "code_change"}
        blocked = self.make_item("gate-blocked", "Blocked", "Blocked description")
        self.store.transition(blocked, expected_rev=1, status="blocked", actor="worker",
                              wait=wait, reason="Waiting")
        done = self.make_item("gate-done", "Done", "Done description")
        self.store.transition(done, expected_rev=1, status="doing", actor="worker")
        self.store.transition(done, expected_rev=2, status="blocked", actor="worker",
                              wait=wait, reason="Waiting")
        self.store.transition(done, expected_rev=3, status="doing", actor="worker")
        snapshot = self.make_snapshot("gate-run")
        bind_delivery(self.project, done, snapshot["id"], expected_rev=4)
        self.store.transition(done, expected_rev=5, status="done", actor="worker",
                              reason="Finished", snapshot_id=snapshot["id"])
        dropped = self.make_item("gate-dropped", "Dropped", "Dropped description")
        self.store.transition(dropped, expected_rev=1, status="dropped", actor="worker",
                              reason="No longer needed")
        items = (opened, doing, blocked, done, dropped)
        before_files = self.fingerprint()
        before_records = self.store.current_items()

        for item in items:
            result = self.convert_chain(item)
            self.assertEqual(result.returncode, 0, result.stderr)
        for item in (opened, doing, blocked):
            self.write_catalog_candidate(item)
        before_queue = self.queue_rows()
        before_messages = {queue: self.queue_message_fingerprint(queue)
                           for queue in ("work", *CATALOG_QUEUES)}
        before_deliveries = {queue: self.queue_delivery_fingerprint(queue)
                             for queue in ("work", *CATALOG_QUEUES)}
        covered = self.run_script(GATE_SCRIPT, "--project-root", str(self.project.root),
                                  "--catalog-coverage")
        self.assertEqual(covered.returncode, 0, covered.stderr)
        self.assertEqual(json.loads(covered.stdout),
                         {"project": "sample", "checked": len(items), "matched": True,
                          "catalog_coverage": True})
        self.assertEqual(self.queue_rows(), before_queue)
        self.assertEqual(self.fingerprint(), before_files)
        self.assertEqual(self.store.current_items(), before_records)
        self.assertEqual({queue: self.queue_message_fingerprint(queue)
                          for queue in ("work", *CATALOG_QUEUES)}, before_messages)
        self.assertEqual({queue: self.queue_delivery_fingerprint(queue)
                          for queue in ("work", *CATALOG_QUEUES)}, before_deliveries)
        # Work-history and indexed catalog queries are non-consuming.

    def test_catalog_coverage_refuses_a_missing_active_candidate(self):
        item = self.make_item("gate-catalog-missing", "Uncovered", "Active source item")
        converted = self.convert_chain(item)
        self.assertEqual(converted.returncode, 0, converted.stderr)
        before_files = self.fingerprint()
        before_records = self.store.current_items()
        before_messages = {queue: self.queue_message_fingerprint(queue)
                           for queue in ("work", *CATALOG_QUEUES)}
        before_deliveries = {queue: self.queue_delivery_fingerprint(queue)
                             for queue in ("work", *CATALOG_QUEUES)}

        for mode in ("--catalog-coverage", "--catalog-status"):
            gate = self.run_script(GATE_SCRIPT, "--project-root", str(self.project.root), mode)
            self.assertEqual(gate.returncode, 1, gate.stdout)
            self.assertEqual(gate.stdout, "")
            self.assertIn(f"missing live catalog candidate for {item}", gate.stderr)
        self.assertEqual(self.fingerprint(), before_files)
        self.assertEqual(self.store.current_items(), before_records)
        self.assertEqual({queue: self.queue_message_fingerprint(queue)
                          for queue in ("work", *CATALOG_QUEUES)}, before_messages)
        self.assertEqual({queue: self.queue_delivery_fingerprint(queue)
                          for queue in ("work", *CATALOG_QUEUES)}, before_deliveries)

    def test_catalog_coverage_refuses_a_stale_candidate_after_source_completion(self):
        item = self.make_item("gate-catalog-stale", "Closed", "Previously active source item")
        converted = self.convert_chain(item)
        self.assertEqual(converted.returncode, 0, converted.stderr)
        self.write_catalog_candidate(item)
        self.store.transition(item, expected_rev=1, status="doing", actor="worker")
        snapshot = self.make_snapshot("catalog-stale-run")
        bind_delivery(self.project, item, snapshot["id"], expected_rev=2)
        self.store.transition(item, expected_rev=3, status="done", actor="worker",
                              reason="Finished", snapshot_id=snapshot["id"])
        converted = self.convert_chain(item)
        self.assertEqual(converted.returncode, 0, converted.stderr)
        before_files = self.fingerprint()
        before_records = self.store.current_items()
        before_messages = {queue: self.queue_message_fingerprint(queue)
                           for queue in ("work", *CATALOG_QUEUES)}
        before_deliveries = {queue: self.queue_delivery_fingerprint(queue)
                             for queue in ("work", *CATALOG_QUEUES)}

        gate = self.run_script(GATE_SCRIPT, "--project-root", str(self.project.root),
                               "--catalog-coverage")
        self.assertEqual(gate.returncode, 1, gate.stdout)
        self.assertEqual(gate.stdout, "")
        self.assertIn(f"stale catalog candidate for {item}", gate.stderr)
        self.assertEqual(self.fingerprint(), before_files)
        self.assertEqual(self.store.current_items(), before_records)
        self.assertEqual({queue: self.queue_message_fingerprint(queue)
                          for queue in ("work", *CATALOG_QUEUES)}, before_messages)
        self.assertEqual({queue: self.queue_delivery_fingerprint(queue)
                          for queue in ("work", *CATALOG_QUEUES)}, before_deliveries)

    def test_native_status_respects_smoke_freeze(self):
        item = self.make_item("gate-frozen", "Blocked", "Description")
        self.store.transition(item, expected_rev=1, status="blocked", actor="worker", reason="Wait",
                              wait={"kind": "code_change"})
        (self.project.workspace / "gate-frozen-change.txt").write_text("changed", encoding="utf-8")
        self.make_snapshot("gate-frozen-2")
        live = self.project.status()
        self.assertNotIn("native_source", live)
        self.assertNotIn("open_count", live)
        self.assertEqual(live["blocked_work"]["total"], 1)
        self.assertEqual(live["work_order"]["status"], "absent")
        self.mark()
        marker = self.project.root / "smoke-ownership.json"
        for unsafe in (False, True):
            if unsafe:
                marker.unlink()
                marker.mkdir()
            frozen = self.project.status()
            self.assertEqual(frozen["native_source"]["status"], "frozen")
            self.assertIsNone(frozen["blocked_work"]["total"])
            self.assertFalse(frozen["blocked_work"]["coverage_complete"])
            self.assertEqual(frozen["work_order"]["status"], "unavailable")

    def test_catalog_status_uses_retained_inventory_without_consuming(self):
        def state():
            return self.fingerprint(), [(self.queue_message_fingerprint(q), self.queue_delivery_fingerprint(q))
                                        for q in ("work", *CATALOG_QUEUES)]

        def inventory():
            before = state()
            result = self.run_script(GATE_SCRIPT, "--project-root", str(self.project.root), "--catalog-status")
            self.assertEqual(state(), before)
            return result

        wait = {"kind": "code_change"}
        for status in ("blocked", "doing"):
            item = self.make_item("gate-status-" + status, status, "Description")
            self.store.transition(item, expected_rev=1, status=status, actor="worker", wait=wait, reason="Wait")
            converted = self.convert_chain(item)
            self.assertEqual(converted.returncode, 0, converted.stderr)
            self.write_catalog_candidate(item)
        self.make_item("native-only", "Open", "Not converted")
        self.mark()
        result = inventory()
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["active"], 2)
        self.assertEqual(report["blocked_by_kind"], {"code_change": 1})
        self.assertEqual(report["held_doing_by_kind"], {"code_change": 1})
        self.assertTrue(report["inventory_complete"])
        self.assertTrue(report["evidence_complete"])
        self.assertEqual(report["liveness_counts"],
                         {"due": 0, "pending": 2, "impossible": 0, "unknown": 0})
        self.assertFalse(report["truncated"])
        self.assertIn({"item": item, "status": "doing", "rev": 2, "holder": "role:worker",
                       "kind": "code_change", "liveness": "pending",
                       "liveness_reason": "code_unchanged"}, report["items"])
        with patch.dict(os.environ, self.env()), patch.object(GATE, "INVENTORY_PAGE_ROWS", 1):
            page = GATE.catalog_status(self.project.root, SCHEMA, 1, 1)
        self.assertEqual(page, dict(report, items=[min(report["items"], key=lambda row: row["item"])],
                                    overflow_count=1, truncated=True))

        seed = "e" * 32
        self.project.kernel_queues.append("work_catalog", {
            "kind": "active", "item": ITEM_B, "seed_event": seed,
        }, "role:worker", id=CATALOG.catalog_id(ITEM_B, seed), refs=[])
        failed = inventory()
        self.assertEqual((failed.returncode, failed.stdout), (1, ""))
        self.assertIn("incomplete catalog evidence", failed.stderr)

    def test_catalog_status_outside_fact(self):
        with patch.object(sys, "path", [str(GATE_SCRIPT.parent), *sys.path]):
            import work_writer

        config = self.file.read_text()
        facts = """
[queues.facts]
write = ["host"]
read = ["operator"]
remove = ["operator"]
query_indexes = ["outside_fact_digest"]
[queues.facts.schema]
body = {type="string", max=100}
outside_fact_digest = {type="digest"}
"""
        self.file.write_text(config + facts)
        store = GATE.QueueStore(self.project.root, load(self.file).queues)
        wait = {"kind": "outside_fact", "queue": "facts", "observation": "Ready"}
        body = {"body": "Ready", "outside_fact_digest": hashlib.sha256(b"Ready").hexdigest()}
        seed = work_writer.append_seed(store, SCHEMA, actor="worker", idempotency_key="fact", title="Wait")
        doing = work_writer.append_transition(store, SCHEMA, previous=GATE.retained_work(store, SCHEMA, 1, None)[0],
                                              previous_event_id=seed["message"]["id"], expected_rev=1,
                                              status="doing", actor="worker")
        view, = GATE.retained_work(store, SCHEMA, 1, None)
        work_writer.append_blocked(store, SCHEMA, previous=view, previous_event_id=doing["message"]["id"],
                                   expected_rev=2, actor="worker", reason="Wait", wait=wait)
        self.write_catalog_candidate(view["item"])

        def evidence():
            root = self.project.root / "queues" / "facts"
            return {p: p.read_bytes() for p in root.rglob("*") if p.is_file()}

        def check(state, reason):
            before = evidence()
            with patch.dict(os.environ, self.env()):
                report = GATE.catalog_status(self.project.root, SCHEMA, 1, 1)
            row, = report["items"]
            self.assertEqual((row["liveness"], row["liveness_reason"]), (state, reason))
            self.assertEqual(before, evidence())

        notice = store.append("facts", body, "host")
        store.append("facts", body, "host", deliver_at="2100-01-01T00:00:00+00:00")
        check("due", "single_due_match")
        observe = GATE.outside_observer(store, 1)
        self.assertEqual(observe(dict(wait, queue="work")), ("unknown", "unsupported_queue"))
        self.assertEqual(observe(wait), ("due", "single_due_match"))
        self.assertEqual(observe(wait), ("unknown", "budget_exhausted"))
        store.remove(notice["id"], "operator")
        check("unknown", "no_live_match")
        self.file.write_text(config + facts.replace('read = ["operator"]', 'read = ["host"]'))
        check("unknown", "missing_evidence")

    def test_catalog_status_distinguishes_retained_targets_and_missing_publication(self):
        def inventory():
            result = self.run_script(GATE_SCRIPT, "--project-root", str(self.project.root), "--catalog-status")
            self.assertEqual(result.returncode, 0, result.stderr)
            report = json.loads(result.stdout)
            self.assertTrue(report["inventory_complete"])
            return report, {row["item"]: row["liveness_reason"] for row in report["items"]}

        def block(key, wait):
            item = self.make_item(key, key, "Description")
            self.store.transition(item, expected_rev=1, status="blocked", actor="worker", wait=wait, reason="Wait")
            converted = self.convert_chain(item)
            self.assertEqual(converted.returncode, 0, converted.stderr)
            self.write_catalog_candidate(item)
            return item

        self.make_snapshot("gate-live-run")
        target = self.make_item("gate-target", "Target", "Description")
        waiter = block("gate-object", {"kind": "object_resolved", "subject": {"type": "work_item", "id": target}})
        code = block("gate-code", {"kind": "code_change"})
        (self.project.workspace / "gate-change.txt").write_text("changed", encoding="utf-8")
        self.make_snapshot("gate-live-run-2")
        changed = block("gate-changed", {"kind": "code_change"})
        # target stays a native-only active item: never converted, so the
        # retained catalog cannot prove its absence.
        self.assertEqual(self.store.current(target)["status"], "open")
        report, reasons = inventory()
        states = {row["item"]: row["liveness"] for row in report["items"]}
        self.assertEqual(states, {waiter: "unknown", code: "due", changed: "pending"})
        self.assertFalse(report["evidence_complete"])
        self.assertEqual(report["liveness_counts"], {"due": 1, "pending": 1, "impossible": 0, "unknown": 1})
        self.assertEqual(reasons, {waiter: "target_absent_from_catalog", code: "code_changed",
                                   changed: "code_unchanged"})

        self.store.transition(target, expected_rev=1, status="dropped", actor="worker", reason="Closed")
        converted = self.convert_chain(target)
        self.assertEqual(converted.returncode, 0, converted.stderr)
        self.mark()
        (self.project.root / "current.json").unlink()
        report, reasons = inventory()
        self.assertFalse(report["evidence_complete"])
        self.assertEqual(report["liveness_counts"], {"due": 1, "pending": 0, "impossible": 0, "unknown": 2})
        self.assertEqual(reasons, {waiter: "target_terminal", code: "missing_evidence", changed: "missing_evidence"})

    def test_retired_item_sidecar_projects_dropped_and_passes_the_gate(self):
        reason = "Retired at the revision limit"
        item = self.make_item("gate-retired", "Retired", "Retired description")
        self.store.transition(item, expected_rev=1, status="doing", actor="worker",
                              reason="Claimed")
        snapshot = self.make_snapshot("gate-retirement-run")
        bind_delivery(self.project, item, snapshot["id"], expected_rev=2)
        directory = self.project.root / "work-items" / item
        template = json.loads((directory / "3.json").read_text(encoding="utf-8"))
        previous = template
        for rev in range(4, MAX_REVISIONS):
            status = "open" if rev % 2 == 0 else "doing"
            record = {**template, "rev": rev, "status": status,
                      "holder": "worker" if status == "doing" else None,
                      "transition": {"from": previous["status"], "to": status}}
            write_fixture_json(directory / f"{rev}.json", record)
            previous = record
        self.store.transition(item, expected_rev=MAX_REVISIONS - 1, status="doing",
                              actor="worker", snapshot_id=snapshot["id"])
        self.store.transition(item, expected_rev=MAX_REVISIONS, status="dropped",
                              actor="worker", reason=reason)
        retirement = json.loads((directory / "retirement.json").read_text(encoding="utf-8"))
        self.assertEqual(retirement["request"]["expected_rev"], MAX_REVISIONS)
        self.assertEqual(retirement["request"]["status"], "dropped")
        expected = self.store.current_items()
        self.assertEqual(len(expected), 1)
        self.assertEqual(expected[0]["status"], "dropped")
        self.assertEqual(expected[0]["rev"], MAX_REVISIONS)
        self.assertEqual(expected[0]["reason"], reason)
        before_files = self.fingerprint()

        planned = self.run_script(CONVERT_SCRIPT, "--project-root", str(self.project.root),
                                  "--item", item, "--dry-run")
        self.assertEqual(planned.returncode, 0, planned.stderr)
        messages = [json.loads(line) for line in planned.stdout.splitlines()]
        completion = messages[-2]["body"]
        self.assertEqual(completion["kind"], "completion")
        self.assertEqual(completion["status"], "dropped")
        self.assertEqual(completion["reason"], reason)
        self.assertEqual(completion["rev"], MAX_REVISIONS)
        self.assertNotIn("snapshot", completion)
        self.assertNotIn("checks", completion)
        self.assertNotIn("holder", completion)

        queue = self.project.kernel_queues
        for message in messages:
            queue.append("work", message["body"], "host", id=message["id"],
                         refs=message.get("refs", []))
        gate = self.run_script(GATE_SCRIPT, "--project-root", str(self.project.root))
        self.assertEqual(gate.returncode, 0, gate.stderr)
        self.assertEqual(json.loads(gate.stdout),
                         {"project": "sample", "checked": 1, "matched": True})
        self.assertEqual(self.store.current_items(), expected)
        self.assertEqual(self.fingerprint(), before_files)

    def test_gate_refuses_a_same_named_project_from_another_config(self):
        dropped = self.make_item("gate-wrong-root", "Unconverted", "Source A")
        self.store.transition(dropped, expected_rev=1, status="dropped", actor="worker",
                              reason="Not converted")
        before = self.fingerprint()

        other_config_file = self.root / "other-config" / "config.toml"
        configure(other_config_file, None)
        other_data = self.root / "other-data"
        text = other_config_file.read_text(encoding="utf-8").replace(
            'data_dir = "~/.local/state/mizu"',
            "data_dir = " + json.dumps(str(other_data)), 1)
        other_config_file.write_text(text, encoding="utf-8")
        other_config = load(other_config_file)
        other_source = self.root / "other-source"
        other_source.mkdir()
        other_goal = self.root / "other-GOAL.md"
        other_goal.write_text("Empty independent project.\n", encoding="utf-8")
        other_project = initialize(
            other_config, "sample", other_source, other_goal,
            ["worker", "searcher", "reviewer", "reporter", "consult"],
            ["python3 -m unittest"])
        self.assertNotEqual(other_project.root.resolve(), self.project.root.resolve())
        self.assertEqual(other_project.work_items.current_items(), [])

        env = self.env()
        env["MIZU_CONFIG"] = str(other_config_file)
        gate = subprocess.run([sys.executable, str(GATE_SCRIPT), "--project-root",
                               str(self.project.root)], capture_output=True, text=True,
                              env=env, check=False)
        self.assertEqual(gate.returncode, 1, gate.stdout)
        self.assertEqual(gate.stdout, "")
        self.assertIn("does not match configured project root", gate.stderr)

        converted = subprocess.run(
            [sys.executable, str(CONVERT_SCRIPT), "--project-root", str(self.project.root),
             "--item", dropped], capture_output=True, text=True, env=env, check=False)
        self.assertEqual(converted.returncode, 1, converted.stdout)
        self.assertEqual(converted.stdout, "")
        self.assertIn("does not match configured project root", converted.stderr)
        self.assertEqual(other_project.kernel_queues._head("work"), 0)
        self.assertEqual(self.fingerprint(), before)
        self.assertEqual(self.store.current_items()[0]["id"], dropped)

    def test_empty_store_without_an_index_is_a_complete_empty_inventory(self):
        gate = self.run_script(GATE_SCRIPT, "--project-root", str(self.project.root))
        self.assertEqual(gate.returncode, 0, gate.stderr)
        self.assertEqual(json.loads(gate.stdout),
                         {"project": "sample", "checked": 0, "matched": True})

    def test_gate_refuses_a_missing_source_index_row(self):
        included = self.make_item("gate-index-included", "Included", "Included body")
        omitted = self.make_item("gate-index-omitted", "Omitted", "Omitted body")
        for item in (included, omitted):
            self.store.transition(item, expected_rev=1, status="dropped", actor="worker",
                                  reason="Closed")
        converted = self.convert_chain(included)
        self.assertEqual(converted.returncode, 0, converted.stderr)
        before_files = self.fingerprint()

        # Simulate exactly the derived-index omission: the valid closed source
        # chain remains, but the indexed inventory no longer returns its id.
        db = sqlite3.connect(self.store._ledger.path)
        try:
            self.assertEqual(db.execute("DELETE FROM items WHERE id=?", (omitted,)).rowcount, 1)
            db.commit()
        finally:
            db.close()
        report = self.store.audit()
        self.assertFalse(report["consistent"])
        self.assertEqual(report["items"], 2)
        self.assertEqual(report["divergent_count"], 1)

        gate = self.run_script(GATE_SCRIPT, "--project-root", str(self.project.root))
        self.assertEqual(gate.returncode, 1, gate.stdout)
        self.assertEqual(gate.stdout, "")
        self.assertIn("source/index audit is incomplete or divergent", gate.stderr)
        self.assertEqual(self.fingerprint(), before_files)

    def test_paged_inventory_conversion_and_gate_cover_101_closed_items(self):
        root = self.project.root
        expected = {}
        for i in range(103):
            title = f"Item {i}"
            item = self.make_item(f"paged-{i}", title, "Body", origin="paged")
            state = {"item": item, "title": title, "body": "Body", "kind": "item",
                     "status": "open", "rev": 1, "origin": '"paged"\n',
                     "created_at": self.store.get(item)["created_at"]}
            if i < 101:
                self.store.transition(item, expected_rev=1, status="dropped", actor="worker",
                                      reason="Closed")
                state.update(kind="completion", status="dropped", rev=2, reason="Closed",
                             delivery_schema=1, delivery=canonical(None).decode("utf-8"),
                             **proof_fields({"delivery_schema": 1}))
            else:
                # The item event carries the creation role; a completion does not.
                state["creator"] = "worker"
            expected[item] = state
        before = self.fingerprint()

        dry_run = self.run_script(CONVERT_SCRIPT, "sample", "--limit", "1", "--closed", "100",
                                  "--dry-run")
        self.assertEqual(dry_run.returncode, 0, dry_run.stderr)
        projections = [json.loads(line)["body"] for line in dry_run.stdout.splitlines()]
        self.assertEqual(len(projections), len(expected))
        self.assertEqual({row["item"]: row["status"] for row in projections},
                         {item: row["status"] for item, row in expected.items()})
        self.assertEqual(self.queue_rows(), [])

        def convert(item):
            # Use the real planner and queue append without spawning a CLI for every event.
            _, messages = CONVERTER.chain_plan(root, item, SCHEMA)
            for message in messages:
                self.project.kernel_queues.append("work", message["body"], "host",
                                                  id=message["id"], refs=message.get("refs"))

        first = self.store.page_closed(limit=100)
        last = self.store.page_closed(cursor=first["next_cursor"], limit=100)
        self.assertEqual((len(first["items"]), len(last["items"])), (100, 1))
        missing = last["items"][0]["id"]
        for item in expected:
            if item != missing:
                convert(item)
        before_work_deliveries = self.queue_delivery_fingerprint("work")
        gate = self.run_script(GATE_SCRIPT, "--project-root", str(root))
        self.assertEqual(gate.returncode, 1, gate.stdout)
        self.assertIn("missing a converted chain message", gate.stderr)
        self.assertEqual(self.queue_delivery_fingerprint("work"), before_work_deliveries)

        convert(missing)
        before_work_deliveries = self.queue_delivery_fingerprint("work")
        gate = self.run_script(GATE_SCRIPT, "--project-root", str(root))
        self.assertEqual(gate.returncode, 0, gate.stderr)
        self.assertEqual(json.loads(gate.stdout), {"project": "sample", "checked": 103,
                                                   "matched": True})
        self.assertEqual(self.queue_delivery_fingerprint("work"), before_work_deliveries)
        view = self.run_script(VIEW_SCRIPT, "sample")
        self.assertEqual(view.returncode, 0, view.stderr)
        self.assertEqual(json.loads(view.stdout),
                         {"project": "sample",
                          "items": [expected[item] for item in sorted(expected)],
                          "coverage": "replayed_work_items_only",
                          "source_coverage_proved": False,
                          "replay_page_budget": 64})
        self.assertEqual(self.fingerprint(), before)

    def test_gate_covers_510_rows_with_long_seed_bodies(self):
        payload = "d" * 4000
        scope = "s" * 4000
        for number in range(255):
            item = self.make_item(f"byte-page-{number}", f"Large item {number}",
                                  payload, scope=scope)
            _, messages = CONVERTER.chain_plan(self.project.root, item, SCHEMA)
            self.assertEqual(len(messages), 2)
            self.assertGreaterEqual(len(canonical(messages[0]["body"])), 8000)
            for message in messages:
                self.project.kernel_queues.append(
                    "work", message["body"], "host", id=message["id"],
                    refs=message.get("refs"))

        self.assertEqual(len(self.queue_message_fingerprint("work")), 510)
        source_before = self.store.current_items()
        messages_before = self.queue_message_fingerprint("work")
        deliveries_before = self.queue_delivery_fingerprint("work")
        gate = self.run_script(GATE_SCRIPT, "--project-root", str(self.project.root),
                               "--pages", "1")
        self.assertEqual(gate.returncode, 0, gate.stderr)
        self.assertEqual(json.loads(gate.stdout), {
            "project": "sample", "checked": 255, "matched": True})
        self.assertEqual(self.store.current_items(), source_before)
        self.assertEqual(self.queue_message_fingerprint("work"), messages_before)
        self.assertEqual(self.queue_delivery_fingerprint("work"), deliveries_before)


class GateRules(unittest.TestCase):
    def test_changed_queue_body_from_a_hand_built_row_is_refused(self):
        seed = row("item", ITEM_A, 1, 1, body="Original body", status="open")
        store_view = GATE.project([seed], SCHEMA)
        changed = row("item", ITEM_A, 1, 1, body="Altered body", status="open")
        queue_view = GATE.project([changed], SCHEMA)
        with self.assertRaisesRegex(GATE.ConversionError, "does not reproduce"):
            GATE.compare_views(store_view, queue_view, [ITEM_A])

    def test_missing_or_changed_completion_proof_is_refused(self):
        seed = row("item", ITEM_A, 1, 1, body="Body", status="open")
        terminal = row("transition", ITEM_A, 2, 2, body="Body", status="done")
        completion = row("completion", ITEM_A, 2, 3, body="Body", status="done",
                         **proof_fields({"statement": "Stored"}))
        store_view = GATE.project([seed, terminal, completion], SCHEMA)
        changed = (
            row("completion", ITEM_A, 2, 3, body="Body", status="done"),
            row("completion", ITEM_A, 2, 3, body="Body", status="done",
                **proof_fields({"statement": "Changed"})),
        )
        for other in changed:
            with self.subTest(body=other["body"]):
                if "proof_bundle" not in other["body"]:
                    with self.assertRaisesRegex(
                            GATE.ConversionError, "done completion has no digest-bound proof bundle"):
                        GATE.project([seed, terminal, other], SCHEMA)
                    continue
                queue_view = GATE.project([seed, terminal, other], SCHEMA)
                with self.assertRaisesRegex(GATE.ConversionError, "does not reproduce"):
                    GATE.compare_views(store_view, queue_view, [ITEM_A])

    def test_missing_seal_is_refused_even_with_matching_inventory(self):
        seed = row("item", ITEM_A, 1, 1, body="Current view", status="open")
        seed["id"] = CONVERTER.chain_message_id(ITEM_A, 1, "item")
        manifest = CONVERTER.chain_manifest([seed])
        seal_body = {"kind": "transition", "item": ITEM_A, "rev": 1,
                     "title": "Title", "status": "open",
                     "reason": CONVERTER.CHAIN_SEAL_REASON,
                     "body": canonical(manifest).decode("utf-8").rstrip("\n")}
        seal = {"seq": 2,
                "id": CONVERTER.chain_seal_id(ITEM_A, manifest["count"],
                                               manifest["digest"]),
                "body": seal_body, "refs": [seed["id"]], "queue": "work"}
        inventory = {**seed, "seq": 3,
                     "id": CONVERTER.inventory_id(seed["body"], [])}

        self.assertEqual(GATE.project([seed, seal], SCHEMA),
                         GATE.project([seed, inventory], SCHEMA))
        with self.assertRaisesRegex(GATE.ConversionError, "missing a converted chain message"):
            GATE.require_chain_rows([seed, seal], [seed, inventory])

    def test_converted_chain_row_bodies_and_refs_must_match(self):
        seed = row("item", ITEM_A, 1, 1, body="Current view", status="open")
        seed["id"] = "a" * 32
        seal = row("transition", ITEM_A, 1, 2, body="manifest", status="open",
                   reason="chain-seal-v1")
        seal["id"] = "b" * 32
        seal["refs"] = [seed["id"]]
        expected = [seed, seal]

        GATE.require_chain_rows(expected, expected)
        changed_body = {**seal, "body": {**seal["body"], "body": "changed"}}
        with self.assertRaisesRegex(GATE.ConversionError, "body does not match"):
            GATE.require_chain_rows(expected, [seed, changed_body])
        changed_refs = {**seal, "refs": ["c" * 32]}
        with self.assertRaisesRegex(GATE.ConversionError, "refs do not match"):
            GATE.require_chain_rows(expected, [seed, changed_refs])

    def test_matching_completion_proof_compares_equal(self):
        seed = row("item", ITEM_A, 1, 1, body="Body", status="open")
        terminal = row("transition", ITEM_A, 2, 2, body="Body", status="done")
        completion = row("completion", ITEM_A, 2, 3, body="Body", status="done",
                         **proof_fields({"statement": "Stored"}))
        store_view = GATE.project([seed, terminal, completion], SCHEMA)
        queue_view = GATE.project([seed, terminal, completion], SCHEMA)
        GATE.compare_views(store_view, queue_view, [ITEM_A])

    def test_extra_and_missing_queue_items_are_refused(self):
        seed_a = row("item", ITEM_A, 1, 1)
        seed_b = row("item", ITEM_B, 1, 2)
        view_a = GATE.project([seed_a], SCHEMA)
        view_ab = GATE.project([seed_a, seed_b], SCHEMA)
        with self.assertRaisesRegex(GATE.ConversionError, "absent from the store inventory"):
            GATE.compare_views(view_a, view_ab, [ITEM_A])
        with self.assertRaisesRegex(GATE.ConversionError, "missing stored work items"):
            GATE.compare_views(view_ab, view_a, [ITEM_A, ITEM_B])
        GATE.compare_views(view_ab, view_ab, [ITEM_B, ITEM_A])  # canonical sorting

    def test_inventory_count_must_match_authoritative_source_count(self):
        audit = {"items": 2, "index": "complete", "consistent": True,
                 "repaired": False, "corrupt": [], "corrupt_count": 0,
                 "divergent": [], "divergent_count": 0}
        page = {"open": inventory_page([ITEM_A]), "closed": inventory_page([])}
        with patch.object(CONVERTER, "cli", side_effect=[json.dumps(audit), json.dumps(page)]):
            with self.assertRaisesRegex(CONVERTER.ConversionError,
                                        "inventory count disagrees with source index audit"):
                CONVERTER.read_inventory("sample")

    def test_later_inventory_pages_fail_before_conversion_or_replay(self):
        root = ROOT / "sample"
        item_c = "wi_" + "c" * 32
        for section in ("open", "closed"):
            other = "open" if section == "closed" else "closed"
            first = {section: inventory_page([ITEM_A], next_cursor="resume", overflow=2),
                     other: inventory_page([])}
            later = inventory_page([ITEM_B, item_c], cursor="resume", total=3)
            cases = (
                (CONVERTER.ConversionError("CLI failed: lost page"), "lost page"),
                ("{", "invalid inventory JSON"),
                ("{}", "page is not an object"),
                ({**later, "cursor": None}, "input cursor"),
                ({**later, "total": 2}, "total disagrees"),
                ({**later, "items": later["items"] * 51}, "bounded item list"),
                ({**later, "items": later["items"][:1]}, "overflow disagrees"),
                ({**later, "truncated": True}, "coverage flags"),
                ({**later, "coverage_complete": False}, "coverage flags"),
                ({**later, "next_cursor": "extra"}, "null next cursor"),
                (inventory_page([ITEM_B], cursor="resume", overflow=1, total=3),
                 "no advancing next cursor"),
                (inventory_page([ITEM_B], cursor="resume", next_cursor="resume", overflow=1, total=3),
                 "no advancing next cursor"),
                (inventory_page([], cursor="resume", next_cursor="later", overflow=2, total=3),
                 "no advancing next cursor"),
                (inventory_page([ITEM_A, ITEM_B], cursor="resume", total=3), "duplicate work item"),
                (inventory_page(["wi_bad", ITEM_B], cursor="resume", total=3), "invalid work item id"),
            )
            audit = json.dumps({"items": 3, "index": "complete", "consistent": True,
                                "repaired": False, "corrupt": [], "corrupt_count": 0,
                                "divergent": [], "divergent_count": 0})
            audit_call = call(["work-items", "sample", "--audit"])
            start = call(["work-items", "sample", "--limit", "100", "--closed", "100",
                          "--closed-cursor", ""])
            resume = call(["work-items", "sample", "--limit", "100", "--closed", "0",
                           "--cursor", "resume"] if section == "open" else
                          ["work-items", "sample", "--limit", "1", "--closed", "100",
                           "--closed-cursor", "resume"])
            for page, diagnostic in cases:
                later_output = json.dumps({section: page}) if isinstance(page, dict) else page
                for main, args in ((GATE.main, ["--project-root", str(root)]),
                                   (CONVERTER.main, ["sample", "--limit", "100", "--closed", "100"])):
                    with self.subTest(section=section, page=page, main=main.__module__), \
                            patch.object(CONVERTER, "cli", side_effect=[audit, json.dumps(first), later_output]) as cli, \
                            patch.object(GATE, "bind_project_root", side_effect=lambda root, _name: root) as bind, \
                            patch.object(GATE, "chain_rows") as replay, contextlib.redirect_stderr(io.StringIO()) as err:
                        self.assertEqual(main(args), 1)
                        self.assertIn(diagnostic, err.getvalue())
                        self.assertEqual(cli.call_args_list, [audit_call, start, resume])
                        replay.assert_not_called()

    def test_chain_rows_carry_declared_ids_and_sequences(self):
        messages = [
            {"id": "a" * 32, "body": {"kind": "item", "item": ITEM_A, "rev": 1}},
            {"id": "b" * 32, "body": {"kind": "completion", "item": ITEM_A, "rev": 1}},
        ]
        root = Path("sample")
        with patch.object(GATE, "chain_plan", return_value=("sample", messages)) as planned:
            rows = GATE.chain_rows(root, [ITEM_A], SCHEMA)
        planned.assert_called_once_with(root, ITEM_A, SCHEMA)
        self.assertEqual([r["seq"] for r in rows], [1, 2])
        self.assertEqual([r["id"] for r in rows], ["a" * 32, "b" * 32])
        self.assertEqual([r["body"] for r in rows], [m["body"] for m in messages])
        with patch.object(GATE, "chain_plan", return_value=("other", messages)):
            with self.assertRaisesRegex(GATE.ConversionError, "different project"):
                GATE.chain_rows(root, [ITEM_A], SCHEMA)
        with patch.object(GATE, "chain_plan",
                          return_value=("sample", [messages[0], messages[0]])):
            with self.assertRaisesRegex(GATE.ConversionError, "duplicate converted message id"):
                GATE.chain_rows(root, [ITEM_A], SCHEMA)

    def test_retained_head_probe(self):
        for pages in (1, 65, GATE.MAX_HISTORY_PAGES):
            probe = pages * GATE.PAGE_LIMIT + 1
            with patch.object(GATE, "query_page", return_value={"high_water": probe}) as query:
                with self.assertRaisesRegex(GATE.ConversionError, "over-budget retained work head"):
                    GATE.retained_work(None, SCHEMA, pages, None)
                self.assertEqual(query.call_args.args[1]["query"]["where"]["value"], probe)
                self.assertLessEqual(probe, GATE.INTEGER_LIMIT)
        self.assertEqual(GATE.history_budget(1, None), 1)
        for invalid in (True, 0, -1, GATE.MAX_HISTORY_PAGES + 1):
            with self.assertRaises(Denied):
                GATE.smoke_owner_provider(None, history_pages=invalid)

    def test_gate_argument_bounds_fail_closed(self):
        root = ROOT / "sample"
        cases = (
            (["--pages", "1"], "argument error"),
            (["--project-root", str(root), "--catalog-status", "--catalog-coverage"], "argument error"),
            (["--project-root", str(root), "--pages", "0"], "--pages must be an integer"),
            (["--project-root", str(root), "--pages", "65"], "--pages must be an integer"),
            (["--project-root", str(root), "--history-pages", "0"], "--history-pages must be an integer"),
            (["--project-root", str(root), "--history-pages", str(GATE.MAX_HISTORY_PAGES + 1)],
             "--history-pages must be an integer"),
            (["--project-root", str(ROOT / "Bad.Name")], "invalid project name"),
        )
        for args, expected in cases:
            with self.subTest(args=args), patch.object(CONVERTER, "cli") as cli_call, \
                    patch.object(GATE, "read_global_messages") as read:
                stderr = io.StringIO()
                with contextlib.redirect_stderr(stderr):
                    code = GATE.main(args)
                self.assertEqual(code, 1)
                self.assertIn(expected, stderr.getvalue())
                self.assertLessEqual(len(stderr.getvalue()), 1024)
                cli_call.assert_not_called()
                read.assert_not_called()


if __name__ == "__main__":
    raise SystemExit(unittest.main())
