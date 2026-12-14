"""Retained queue status and smoke ownership handoff tests."""
import contextlib
import datetime as dt
import hashlib
import io
import json
import os
import stat
import subprocess
import sys
import tomllib
from pathlib import Path
from unittest.mock import patch

import support  # noqa: F401  (puts src on the path)
from support import (DevelopmentWorkFixture, bind_delivery,
                     history_fingerprint, history_message_path, write_fixture_json)
from mizu import smoke_retention, storage
from mizu.config import load
from mizu.errors import Busy, ConfigError, Denied, LimitExceeded
from mizu.fs import lock
from mizu.kernel import invoke
from mizu.kernel.queue_query import query_queue
from mizu.project import Project, initialize

ROOT = Path(__file__).resolve().parents[1]
RETAINED_SCRIPT = ROOT / "examples" / "development" / "work_retained.py"
SCHEMA = tomllib.loads(
    (ROOT / "examples" / "development" / "queues.toml").read_text(encoding="utf-8")
)["queues"]["work"]["schema"]
ITEM_B = "wi_" + "b" * 32
CATALOG_QUEUES = ("work_catalog", "work_catalog_activations",
                  "work_catalog_activation_aborts", "work_catalog_retirements")


with patch.object(sys, "path", [str(RETAINED_SCRIPT.parent), *sys.path]):
    import work_catalog
    import work_retained
    import work_writer


class RetainedWork(DevelopmentWorkFixture):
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

    def seed(self, key, pins=None):
        return work_writer.append_seed(self.project.kernel_queues, SCHEMA, actor="worker",
                                       idempotency_key=key, title=key, smoke_refs=pins,
                                       root=self.project.root)["message"]

    def waiting(self, key, status, wait, pins=None):
        seed = self.seed(key, pins)
        item = seed["body"]["item"]
        state = dict(item=item, title=key, rev=2, status=status)
        fields = {"smoke_refs": pins} if pins else {}
        queue = self.project.kernel_queues
        if wait["kind"] == "code_change":
            wait = dict(wait, digest=self.project.snapshots.get()["code_digest"])
        if status == "blocked":
            fields["wait"] = json.dumps(wait)
        tail = queue.append("work", dict(state, kind="transition", holder="role:worker", **fields),
                            "role:worker", refs=[seed["id"]], id=work_writer._message_id(item, 2, "transition"))
        if status == "doing":
            tail = queue.append("work", dict(state, kind="wait", body=json.dumps(wait)),
                                "role:worker", refs=[tail["id"]])
        self.write_catalog_candidate(item)
        return tail

    def drop(self, message):
        store = self.project.kernel_queues
        view = next(v for v in work_retained.retained_work(store, SCHEMA, 1, None)
                    if v["item"] == message["body"]["item"])
        work_writer.append_drop(store, SCHEMA, previous=view, previous_event_id=message["id"],
                                expected_rev=view["rev"], actor="worker", reason="Finished")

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

        request = work_catalog.existing_candidate_write(query, SCHEMA, item,
                                                  message_lookup=message)
        return store.append(request["queue"], request["body"], "role:worker",
                            id=request["id"], refs=request["refs"])

    def make_item(self, key, title, description):
        record = self.store.create(idempotency_key=key, title=title, actor="worker", description=description)
        return record["record"]["work_item"]["id"]

    def make_snapshot(self, run):
        captured = self.project.snapshots.capture_files(self.project.workspace)
        verification = {"passed": True, "code_digest": captured["code_digest"], "run": run}
        snapshot = self.project.snapshots.create(
            captured, goal="Goal", state="State", run=run, outcome="done",
            summary="Snapshot", verification=verification)
        self.project.snapshots.publish(snapshot)
        return snapshot

    def mark(self):
        write_fixture_json(self.project.root / "smoke-ownership.json",
                           {"version": 1, "provider": "catalog"})

    def staged_providers(self):
        self.lock_work_queue()
        self.mark()
        return {"catalog": work_retained.smoke_owner_provider(load(self.file))}

    def grant_catalog(self, command=None):
        policy = RETAINED_SCRIPT.with_name("queues.toml").read_text()
        extra = policy[policy.index("[queues.work_open_requests]"):
                       policy.index("[queues.work_wait_results]")]
        command = command or [sys.executable, "-I", "-S", str(RETAINED_SCRIPT.with_name("smoke_ownership.py"))]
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
        self.assertEqual(self.seed("pins", [pin])["body"]["item"], item)
        self.write_catalog_candidate(item)

        def refuse(reason):
            with patch.dict(os.environ, self.env()), contextlib.redirect_stderr(io.StringIO()) as err:
                self.assertEqual(work_retained.main(args), 1)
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
        temporary = history_message_path(self.project, item, 1).with_name(".new-12345678")
        temporary.touch()
        refuse("Incomplete retained queue history")
        self.assertTrue(temporary.exists())
        temporary.unlink()
        self.store.explain(item)
        for attempt in range(2):
            passed = self.run_script(dev / RETAINED_SCRIPT.name, *args)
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
        write = work_retained.write_json

        def interrupted(path, value, *, exclusive):
            from mizu.fs import held
            self.assertTrue(exclusive)
            for name in ("control", "work-action", "publication", "records", "queues"):
                self.assertTrue(held(root / "locks" / (name + ".lock")), name)
            write(path, value, exclusive=True)
            raise OSError("uncertain sync")

        def activate():
            return work_retained.smoke_parity(root, SCHEMA, 1, activate="catalog")

        with (patch.dict(os.environ, self.env()), patch.object(work_retained, "write_json", interrupted),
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
            with self.assertRaisesRegex(work_retained.ConversionError, "conflicting"):
                activate()

    def test_marked_work_acl(self):
        config = self.grant_catalog()
        self.mark()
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
        config = self.grant_catalog([sys.executable, "-I", "-S", str(RETAINED_SCRIPT.with_name("smoke_ownership.py")),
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
        self.assertEqual(self.seed("pin", [pin])["body"]["item"], item)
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
        with patch.dict(os.environ, self.env()):
            seed = self.seed("missing", [pin])
            # Neither native live enumeration nor catalog discovery sees this pin.
            self.store.transition(item, expected_rev=1, status="dropped", actor="worker",
                                  reason="Finished")
            before = self.queue_delivery_fingerprint("work")
            with self.assertRaisesRegex(work_retained.ConversionError, "missing live catalog candidate"):
                work_retained.smoke_parity(root, SCHEMA, 1)
            rehearsal = self.file.read_text()
            providers = self.staged_providers()
            for apply in (False, True):
                with self.assertRaisesRegex(Denied, "missing live catalog candidate"):
                    sweep(apply)
                self.assertTrue(pair.is_dir())
            self.assertEqual(before, self.queue_delivery_fingerprint("work"))
            (root / "smoke-ownership.json").unlink()
            self.file.write_text(rehearsal)
            self.drop(seed)
            providers = self.staged_providers()
            self.assertEqual(sweep(True)["retired"], [pin])
            (root / "smoke-ownership.json").unlink()  # Parity checks the pre-handoff layout.
            self.assertEqual(work_retained.smoke_parity(root, SCHEMA, 1)["checked"], 0)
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
        before = history_fingerprint(self.project)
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
        self.assertEqual(history_fingerprint(self.project), before)
        intent = self.project.root / "queues" / "intent.json"
        intent.write_bytes(b"{}")
        with self.assertRaisesRegex(Denied, "Smoke ownership marker"):
            self.store.transition(item, expected_rev=1, status="doing", actor="worker")
        self.assertEqual(intent.read_bytes(), b"{}")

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
        tail = self.waiting("pins", "blocked", {"kind": "code_change", "smoke_refs": pins[1:]}, pins[:2])
        # Release native pins only: neither GC path may fall back to them.
        self.store.transition(item, expected_rev=2, status="doing", actor="worker", smoke_refs=[])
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
        store = self.project.kernel_queues
        view, = work_retained.retained_work(store, SCHEMA, 1, None)
        work_writer.append_transition(store, SCHEMA, previous=view, previous_event_id=tail["id"],
                                      expected_rev=2, actor="worker", status="doing", smoke_refs=[])
        self.assertEqual(sorted(sweep(apply=True)["retired"]), pins)
        self.assertFalse(any(path.exists() for path in pairs))
        self.assertTrue(native_pair.is_dir())

        pair = Path(smoke_retention.publish(data, "c" * 32, {
            "status": "pass", "time": "2035-01-01T00:00:00+00:00", "result": {},
        }, None)["pair"])
        providers = {"catalog": work_retained.smoke_owner_provider(configured)}
        seed = "d" * 32
        self.project.kernel_queues.append("work_catalog", {
            "kind": "active", "item": ITEM_B, "seed_event": seed,
        }, "role:worker", id=work_catalog.catalog_id(ITEM_B, seed), refs=[])
        for apply in (False, True):
            with self.assertRaisesRegex(Denied, "incomplete catalog evidence"):
                sweep(apply=apply)
            self.assertTrue(pair.is_dir())

    def test_smoke_parity_requires_complete_live_field_ownership(self):
        args = ["--project-root", str(self.project.root), "--smoke-parity",
                "--pages", "1", "--history-pages", "65"]

        def refuse():
            with patch.dict(os.environ, self.env()), contextlib.redirect_stderr(io.StringIO()) as err:
                self.assertEqual(work_retained.main(args), 1)
            return err.getvalue()

        pin = "a" * 32
        smoke_retention.publish(self.config.data, pin, {
            "status": "pass", "time": "2035-01-01T00:00:00+00:00", "result": {},
        }, None)
        item = self.store.create(idempotency_key="pins", title="Pins", actor="worker",
                                 smoke_refs=[pin])["record"]["work_item"]["id"]
        self.assertEqual(self.seed("pins", [pin])["body"]["item"], item)
        with patch.object(work_retained, "read_global_messages", wraps=work_retained.read_global_messages) as replay:
            self.assertIn("missing live catalog candidate", refuse())
            self.assertEqual(replay.call_args.args[1], 65)
        self.write_catalog_candidate(item)
        with smoke_retention.retention_apply_lock(self.config.data):
            refuse()
        passed = self.run_script(RETAINED_SCRIPT, *args)
        self.assertEqual(passed.returncode, 0, passed.stderr)
        self.assertEqual(json.loads(passed.stdout), {
            "project": "sample", "checked": 1, "pins": 1, "smoke_parity": True})
        self.store.transition(item, expected_rev=1, status="blocked", actor="worker",
                              smoke_refs=[], wait={"kind": "code_change", "smoke_refs": [pin]})
        with patch.object(work_retained.QueueStore, "_maintain_operations", side_effect=AssertionError):
            self.assertIn("smoke pin ownership mismatch for " + item, refuse())

    def test_catalog_coverage_requires_all_retained_active_items(self):
        args = ["--project-root", str(self.project.root), "--catalog-coverage"]
        seed = self.seed("queue-only")
        result = self.run_script(RETAINED_SCRIPT, *args)
        self.assertEqual(result.returncode, 1)
        self.assertIn("missing live catalog candidate", result.stderr)
        self.write_catalog_candidate(seed["body"]["item"])
        result = self.run_script(RETAINED_SCRIPT, *args)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout), {"project": "sample", "checked": 1,
                                                     "catalog_coverage": True})

        self.drop(seed)
        result = self.run_script(RETAINED_SCRIPT, *args)
        self.assertEqual(result.returncode, 1)
        self.assertIn("stale catalog candidate", result.stderr)

    def test_coverage_refuses_unsealed_chain_beside_live_inventory(self):
        import work_records

        queue = self.project.kernel_queues
        seed = dict(kind="item", title="Incomplete", item=ITEM_B, rev=1, status="open")
        queue.append("work", seed, "host", id=work_records.inventory_id(seed, []))
        chained = dict(seed, created_at="2035-01-01T00:00:00+00:00")
        queue.append("work", chained, "host", id=work_records.chain_message_id_v5(ITEM_B, 1, "item"))
        with self.assertRaisesRegex(work_records.ConversionError, "unsealed retained work chain"):
            work_retained.retained_work(queue, SCHEMA, 1, None)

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
            return history_fingerprint(self.project), [(self.queue_message_fingerprint(q), self.queue_delivery_fingerprint(q))
                                        for q in ("work", *CATALOG_QUEUES)]

        def inventory():
            before = state()
            result = self.run_script(RETAINED_SCRIPT, "--project-root", str(self.project.root), "--catalog-status")
            self.assertEqual(state(), before)
            return result

        wait = {"kind": "code_change"}
        for status in ("blocked", "doing"):
            item = self.waiting("gate-status-" + status, status, wait)["body"]["item"]
        self.make_item("native-only", "Open", "Not on the queue")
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
        with patch.dict(os.environ, self.env()), patch.object(work_retained, "INVENTORY_PAGE_ROWS", 1):
            page = work_retained.catalog_status(self.project.root, SCHEMA, 1, 1)
        self.assertEqual(page, dict(report, items=[min(report["items"], key=lambda row: row["item"])],
                                    overflow_count=1, truncated=True))

        seed = "e" * 32
        self.project.kernel_queues.append("work_catalog", {
            "kind": "active", "item": ITEM_B, "seed_event": seed,
        }, "role:worker", id=work_catalog.catalog_id(ITEM_B, seed), refs=[])
        failed = inventory()
        self.assertEqual((failed.returncode, failed.stdout), (1, ""))
        self.assertIn("incomplete catalog evidence", failed.stderr)

    def test_catalog_status_outside_fact(self):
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
        store = work_retained.QueueStore(self.project.root, load(self.file).queues)
        wait = {"kind": "outside_fact", "queue": "facts", "observation": "Ready"}
        body = {"body": "Ready", "outside_fact_digest": hashlib.sha256(b"Ready").hexdigest()}
        seed = work_writer.append_seed(store, SCHEMA, actor="worker", idempotency_key="fact", title="Wait")
        doing = work_writer.append_transition(store, SCHEMA, previous=work_retained.retained_work(store, SCHEMA, 1, None)[0],
                                              previous_event_id=seed["message"]["id"], expected_rev=1,
                                              status="doing", actor="worker")
        view, = work_retained.retained_work(store, SCHEMA, 1, None)
        work_writer.append_blocked(store, SCHEMA, previous=view, previous_event_id=doing["message"]["id"],
                                   expected_rev=2, actor="worker", reason="Wait", wait=wait)
        self.write_catalog_candidate(view["item"])

        def evidence():
            root = self.project.root / "queues" / "facts"
            return {p: p.read_bytes() for p in root.rglob("*") if p.is_file()}

        def check(state, reason):
            before = evidence()
            with patch.dict(os.environ, self.env()):
                report = work_retained.catalog_status(self.project.root, SCHEMA, 1, 1)
            row, = report["items"]
            self.assertEqual((row["liveness"], row["liveness_reason"]), (state, reason))
            self.assertEqual(before, evidence())

        notice = store.append("facts", body, "host")
        store.append("facts", body, "host", deliver_at="2100-01-01T00:00:00+00:00")
        check("due", "single_due_match")
        observe = work_retained.outside_observer(store, 1)
        self.assertEqual(observe(dict(wait, queue="work")), ("unknown", "unsupported_queue"))
        self.assertEqual(observe(wait), ("due", "single_due_match"))
        self.assertEqual(observe(wait), ("unknown", "budget_exhausted"))
        store.remove(notice["id"], "operator")
        check("unknown", "no_live_match")
        self.file.write_text(config + facts.replace('read = ["operator"]', 'read = ["host"]'))
        check("unknown", "missing_evidence")

    def test_catalog_status_distinguishes_retained_targets_and_missing_publication(self):
        def inventory():
            result = self.run_script(RETAINED_SCRIPT, "--project-root", str(self.project.root), "--catalog-status")
            self.assertEqual(result.returncode, 0, result.stderr)
            report = json.loads(result.stdout)
            self.assertTrue(report["inventory_complete"])
            return report, {row["item"]: row["liveness_reason"] for row in report["items"]}

        def block(key, wait):
            return self.waiting(key, "blocked", wait)["body"]["item"]

        self.make_snapshot("gate-live-run")
        target = self.make_item("gate-target", "Target", "Description")
        waiter = block("gate-object", {"kind": "object_resolved", "subject": {"type": "work_item", "id": target}})
        code = block("gate-code", {"kind": "code_change"})
        (self.project.workspace / "gate-change.txt").write_text("changed", encoding="utf-8")
        self.make_snapshot("gate-live-run-2")
        changed = block("gate-changed", {"kind": "code_change"})
        # The target is active only in native work, so the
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
        self.drop(self.seed("gate-target"))
        self.mark()
        (self.project.root / "current.json").unlink()
        report, reasons = inventory()
        self.assertFalse(report["evidence_complete"])
        self.assertEqual(report["liveness_counts"], {"due": 1, "pending": 0, "impossible": 0, "unknown": 2})
        self.assertEqual(reasons, {waiter: "target_terminal", code: "missing_evidence", changed: "missing_evidence"})

    def test_cli_refuses_wrong_root_and_invalid_modes_before_scanning(self):
        other = self.root / "other" / self.project.root.name
        other.mkdir(parents=True)
        cases = (([], "argument error"),
                 (["--catalog-status", "--catalog-coverage"], "argument error"),
                 (["--catalog-status", "--pages", "65"], "--pages must be an integer"),
                 (["--smoke-parity", "--history-pages", "0"], "--history-pages must be an integer"),
                 (["--activate-smoke", "catalog"], "does not match configured project root"))
        for args, expected in cases:
            with (self.subTest(args=args), patch.dict(os.environ, self.env()),
                  patch.object(work_retained, "retained_catalog", side_effect=AssertionError),
                  contextlib.redirect_stderr(io.StringIO()) as err):
                self.assertEqual(work_retained.main(["--project-root", str(other), *args]), 1)
                self.assertIn(expected, err.getvalue())
                self.assertLessEqual(len(err.getvalue()), 1024)

    def test_retained_head_probe(self):
        for pages in (1, 65, work_retained.MAX_HISTORY_PAGES):
            probe = pages * work_retained.PAGE_LIMIT + 1
            with patch.object(work_retained, "query_page", return_value={"high_water": probe}) as query:
                with self.assertRaisesRegex(work_retained.ConversionError, "over-budget retained work head"):
                    work_retained.retained_work(None, SCHEMA, pages, None)
                self.assertEqual(query.call_args.args[1]["query"]["where"]["value"], probe)
                self.assertLessEqual(probe, work_retained.INTEGER_LIMIT)
        self.assertEqual(work_retained.history_budget(1, None), 1)
        for invalid in (True, 0, -1, work_retained.MAX_HISTORY_PAGES + 1):
            with self.assertRaises(Denied):
                work_retained.smoke_owner_provider(None, history_pages=invalid)
