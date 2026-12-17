import io
import shutil
from contextlib import contextmanager
from pathlib import Path
import tarfile
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import Mock, patch
from support import Fixture, bind_delivery
from mizu.errors import Busy, Denied, LimitExceeded
from mizu.project import Project
from mizu.storage import backup, prune, restore
from mizu import storage, smoke_retention as retention, snapshot as snapshot_module
from mizu.fs import canonical, digest, held
from mizu.web import Web


class RestoreTests(Fixture):
    def test_roundtrip_preserves_uncommitted_code_and_remains_unarmed(self):
        self.project.set_control(paused=True)
        (self.project.workspace / 'app.py').write_text('VALUE = 7\n')
        archive = self.root / 'saved.tar.gz'
        verified = backup(self.project, archive, verify=True)
        self.assertGreater(verified["members"], 0)
        self.assertEqual(verified["default_restore_member_limit"], storage.DEFAULT_RESTORE_MEMBER_COUNT)
        from mizu.cli import execute, parser
        argv = ["--config", str(self.file), "restore", "restored", "--archive", str(archive)]
        self.assertEqual(parser().parse_args(argv).max_members, storage.DEFAULT_RESTORE_MEMBER_COUNT)
        args = parser().parse_args([*argv, "--max-members", str(verified["members"])])
        result = execute(args)
        restored = Project(self.config, 'restored')
        self.assertFalse(result['armed'])
        self.assertTrue(restored.control()['paused'])
        self.assertEqual((restored.workspace / 'app.py').read_text(), 'VALUE = 7\n')
        self.assertEqual(restored.snapshots.get()['outcome'], 'wait')
        self.assertTrue((restored.root / 'spool/editor/.mizu-outbox').is_file())
        with self.assertRaises(Denied):
            restore(self.config, 'restored', archive)

    def test_backup_restores_replayable_run_source_receipts(self):
        self.project.set_control(paused=True)
        cases = {}
        for location in ("local", "archived"):
            run = uuid.uuid4().hex
            raw = f"retained {location} source".encode()
            local_sources = self.project.root / "runs" / run / "sources"
            web = Web(self.config.web, self.config.data / "web-cache", local_sources,
                      "worker", run=run)
            receipt = web.retain("fetch", {
                "url": f"https://example.org/{location}",
                "final_url": f"https://example.org/{location}",
                "content_type": "text/plain", "text": raw.decode(), "sha256": digest(raw),
                "trust": "external-untrusted"}, raw)
            address = f"{run}:{receipt['receipt_id']}"
            self.project.work_items.create(idempotency_key=f"restored-source-{location}",
                                           title="Retain source", actor="worker",
                                           source_refs=[address])
            if location == "archived":
                archived = self.project.root / "source-receipts" / run / "sources"
                archived.mkdir(parents=True)
                (local_sources / receipt["receipt_id"]).rename(archived / receipt["receipt_id"])
            cases[location] = (run, receipt, raw)

        archive = self.root / "sources.tar.gz"
        backup(self.project, archive, verify=True)
        with tarfile.open(archive, "r:gz") as saved:
            names = set(saved.getnames())
        for location, (run, receipt, _) in cases.items():
            parent = "runs" if location == "local" else "source-receipts"
            self.assertIn(f"{parent}/{run}/sources/{receipt['receipt_id']}/receipt.json", names)
        restore(self.config, "restored", archive)
        restored = Project(self.config, "restored")
        reader = Web(self.config.web, self.config.data / "web-cache",
                     restored.root / "runs" / ("c" * 32) / "sources", "searcher",
                     run="c" * 32)
        for location, (run, receipt, raw) in cases.items():
            with self.subTest(location=location):
                replay = reader.replay_foreign(restored.root, run, receipt["receipt_id"], "fetch")
                self.assertEqual(replay["receipt_id"], receipt["receipt_id"])
                self.assertEqual(replay["text"], raw.decode())
                self.assertEqual(replay["producer_run"], run)
        result = prune(restored)["run_retention"]
        self.assertTrue(result["complete"], result)
        for location, (run, receipt, _) in cases.items():
            parent = "runs" if location == "local" else "source-receipts"
            self.assertTrue((restored.root / parent / run / "sources" /
                            receipt["receipt_id"] / "receipt.json").is_file())

        second_archive = self.root / "restored-sources.tar.gz"
        backup(restored, second_archive, verify=True)
        with tarfile.open(second_archive, "r:gz") as saved:
            self.assertIn("source-scope.json", saved.getnames())
        restore(self.config, "restored-again", second_archive)
        restored_again = Project(self.config, "restored-again")
        second_reader = Web(self.config.web, self.config.data / "web-cache",
                            restored_again.root / "runs" / ("d" * 32) / "sources", "searcher",
                            run="d" * 32)
        run, receipt, raw = cases["local"]
        replay = second_reader.replay_foreign(restored_again.root, run,
                                               receipt["receipt_id"], "fetch")
        self.assertEqual(replay["text"], raw.decode())

    def test_role_research_state_roundtrips_without_lock_or_temp_files(self):
        self.project.set_control(paused=True)
        self.project.role_state.replace(
            'searcher', {'coverage': ['first']}, expected_generation=0, run='run-one')
        self.project.role_state.replace(
            'searcher', {'coverage': ['first', 'second']}, expected_generation=1,
            run='run-two')
        state_root = self.project.root / 'role-state'
        (state_root / 'reviewer.json').write_bytes(b'{broken json')
        (state_root / '.new-interrupted').write_bytes(b'not current state')
        before = self.project.role_state.read('searcher')
        before_bytes = (state_root / 'searcher.json').read_bytes()
        self.assertTrue((state_root / 'searcher.lock').exists())

        archive = self.root / 'role-state.tar.gz'
        backup(self.project, archive)
        with tarfile.open(archive, 'r:gz') as saved:
            names = set(saved.getnames())
        self.assertIn('role-state/searcher.json', names)
        self.assertIn('role-state/reviewer.json', names)
        self.assertNotIn('role-state/searcher.lock', names)
        self.assertNotIn('role-state/.new-interrupted', names)

        restore(self.config, 'restored', archive)
        restored = Project(self.config, 'restored')
        self.assertEqual(restored.role_state.read('searcher'), before)
        self.assertEqual((restored.root / 'role-state/searcher.json').read_bytes(), before_bytes)
        self.assertEqual(restored.role_state.read('searcher')['generation'], 2)
        self.assertEqual(restored.role_state.read('not-yet-written'),
                         {'status': 'absent', 'generation': 0, 'record': None})
        self.assertEqual(restored.role_state.read('reviewer'),
                         {'status': 'unavailable', 'generation': None, 'record': None})
        self.assertEqual((restored.root / 'role-state/reviewer.json').read_bytes(), b'{broken json')
        self.assertFalse((restored.root / 'role-state/searcher.lock').exists())
        self.assertFalse((restored.root / 'role-state/.new-interrupted').exists())

    def test_backup_refuses_unrecognized_or_overbound_role_state_entries(self):
        from mizu.role_state import MAX_RECORD_BYTES
        self.project.set_control(paused=True)
        state_root = self.project.root / 'role-state'
        state_root.mkdir(exist_ok=True)
        cases = (
            ('unexpected.bin', b'not a role-state record', Denied),
            ('oversized.json', b'x' * (MAX_RECORD_BYTES + 1), LimitExceeded),
        )
        for name, content, error in cases:
            with self.subTest(name=name):
                path = state_root / name
                path.write_bytes(content)
                with self.assertRaises(error):
                    backup(self.project, self.root / f'{name}.tar.gz')
                path.unlink()

    def test_restore_refuses_nonrecord_or_overbound_role_state_members(self):
        from mizu.role_state import MAX_RECORD_BYTES
        for name in ('role-state/searcher.lock', 'role-state/nested/searcher.json'):
            with self.subTest(name=name), self.assertRaises(Denied):
                restore(self.config, 'restored', self.malicious(name))
        archive = self.root / 'oversized-role-state.tar.gz'
        content = b'x' * (MAX_RECORD_BYTES + 1)
        with tarfile.open(archive, 'w:gz') as tar:
            info = tarfile.TarInfo('role-state/searcher.json')
            info.size = len(content)
            tar.addfile(info, io.BytesIO(content))
        with self.assertRaises(Denied):
            restore(self.config, 'restored', archive)

    def test_preflight_uses_restore_member_contract_without_extracting(self):
        content = b'{}'
        archive = self.root / 'saved.tar.gz'
        with tarfile.open(archive, 'w:gz') as tar:
            info = tarfile.TarInfo('sessions/worker/weird/a\\b.json')
            info.size = len(content)
            tar.addfile(info, io.BytesIO(content))
        with self.assertRaisesRegex(Denied, 'Invalid relative path'):
            storage.validate_backup_archive(archive)
        projects = set((self.config.data / 'projects').iterdir())
        with self.assertRaisesRegex(Denied, 'Invalid relative path'):
            storage.preflight_restore_archive(self.config, archive)
        self.assertEqual(set((self.config.data / 'projects').iterdir()), projects)
        self.assertEqual(list((self.config.data / 'staging/projects').glob('.restore-*')), [])
        clean = self.root / 'clean.tar.gz'
        with tarfile.open(clean, 'w:gz') as tar:
            info = tarfile.TarInfo('sessions/worker/weird/a.json')
            info.size = len(content)
            tar.addfile(info, io.BytesIO(content))
        self.assertEqual(storage.validate_backup_archive(clean), {'members': 1, 'bytes': 2})
        with self.assertRaisesRegex(Denied, 'Backup exceeds restore limits'):
            storage.validate_backup_archive(clean, max_bytes=1)
        with self.assertRaisesRegex(Denied, 'Restore member limit must be positive'):
            storage.validate_backup_archive(clean, max_members=0)
        self.assertEqual([p for p in (self.config.data / 'projects').iterdir()], [self.project.root])

    def test_preflight_validates_without_publishing_a_project(self):
        self.project.set_control(paused=True)
        archive = self.root / 'saved.tar.gz'
        saved = backup(self.project, archive, verify=True)
        projects = set((self.config.data / 'projects').iterdir())
        staging = self.config.data / 'staging/projects'
        locks = set((self.config.data / 'locks').iterdir())
        result = storage.preflight_restore_archive(self.config, archive)
        self.assertTrue(result['project'].startswith('preflight-'))
        self.assertEqual(result['checkpoint'], saved['checkpoint'])
        self.assertEqual(result['archive'], str(archive))
        self.assertEqual(set((self.config.data / 'projects').iterdir()), projects)
        self.assertEqual(list(staging.glob('.restore-*')), [])
        self.assertFalse(held(self.config.data / 'locks' / f"init-{result['project']}.lock"))
        # A fresh project name must not leave a fresh permanent lock file.
        new_locks = set((self.config.data / 'locks').iterdir()) - locks
        self.assertEqual(new_locks - {self.config.data / 'locks' / 'smoke-retention.lock'},
                         {self.config.data / 'locks' / 'init-restore-preflight.lock'})
        restored = restore(self.config, 'restored', archive)
        self.assertEqual(restored['checkpoint'], saved['checkpoint'])

    def test_restore_stage_is_invisible_to_active_retention(self):
        self.project.set_control(paused=True)
        archive = self.root / 'saved.tar.gz'
        backup(self.project, archive)
        data = self.config.data
        staging = data / 'staging/projects'
        original = storage.acceptance.audit
        (data / 'validation').mkdir()
        for fail in (False, True):
            with self.subTest(fail=fail):
                name = f'restored-{int(fail)}'
                active = set((data / 'projects').iterdir())
                smoke_id = str(int(fail) + 1) * 32
                retention.publish(data, smoke_id,
                                  {'status': 'pass', 'time': '2000-01-01T00:00:00+00:00'}, None)
                paused, release = threading.Event(), threading.Event()

                def audit(stage):
                    original(stage)
                    self.assertEqual(stage.parent, staging)
                    self.assertTrue(held(data / 'locks' / f'init-{name}.lock'))
                    paused.set()
                    self.assertTrue(release.wait(10), 'Stage was not released')
                    if fail:
                        raise Denied('Injected restore failure')

                with patch.object(storage.acceptance, 'audit', side_effect=audit), \
                     patch.object(storage, 'sync_dir', wraps=storage.sync_dir) as sync, \
                     ThreadPoolExecutor(max_workers=2) as pool:
                    future = pool.submit(restore, self.config, name, archive)
                    try:
                        self.assertTrue(paused.wait(5), 'Restore did not pause')
                        self.assertEqual(set((data / 'projects').iterdir()), active)
                        self.assertEqual(len(list(staging.glob('.restore-*'))), 1)
                        result = pool.submit(retention.run, data, apply=True).result(timeout=5)
                        self.assertTrue(result['complete'])
                        self.assertEqual(result['retired'], [smoke_id])
                        self.assertFalse(future.done())
                    finally:
                        release.set()
                    if fail:
                        with self.assertRaises(Denied):
                            future.result(timeout=5)
                        self.assertFalse((data / 'projects' / name).exists())
                        sync.assert_not_called()
                    else:
                        self.assertFalse(future.result(timeout=5)['armed'])
                        restored = Project(self.config, name)
                        self.assertTrue(restored.control()['paused'])
                        self.assertEqual((restored.workspace / 'app.py').read_bytes(), b'VALUE = 2\n')
                        self.assertEqual(restored.snapshots.get()['outcome'], 'wait')
                        self.assertEqual([call.args[0] for call in sync.call_args_list],
                                         [staging, data / 'projects'])
                self.assertEqual(list(staging.iterdir()), [])
                self.assertTrue(all(not p.name.startswith('.') for p in (data / 'projects').iterdir()))

    def _backup_with_smoke_reference(self, smoke_id):
        data = self.config.data
        (data / 'validation').mkdir(parents=True, exist_ok=True)
        retention.publish(data, smoke_id, {'status': 'pass',
                          'time': '2000-01-01T00:00:00+00:00'}, None)
        self.project.set_control(paused=True)
        self.project.work_items.create(idempotency_key='pinned', title='Pinned restore',
                                       actor='worker', smoke_refs=[smoke_id])
        archive = self.root / f'{smoke_id}.tar.gz'
        backup(self.project, archive)
        shutil.rmtree(self.project.root)
        return archive

    def test_restore_publication_holds_admission_against_pending_rename(self):
        smoke_id = 'd' * 32
        archive = self._backup_with_smoke_reference(smoke_id)
        data = self.config.data
        pair = data / 'validation' / 'pairs' / smoke_id
        expected = retention.project_identity(pair)
        destination = data / 'projects' / 'restored'
        reached, release = threading.Event(), threading.Event()
        original_rename = storage.os.rename

        def pause_publication(source, target):
            if Path(target) == destination:
                reached.set()
                if not release.wait(10):
                    raise AssertionError('restore publication was not released')
            return original_rename(source, target)

        with patch.object(storage.os, 'rename', side_effect=pause_publication):
            with ThreadPoolExecutor(max_workers=1) as pool:
                future = pool.submit(restore, self.config, 'restored', archive)
                try:
                    self.assertTrue(reached.wait(10), 'restore did not reach publication')
                    with self.assertRaises(Busy):
                        retention.admit_retirement_candidates(data, {smoke_id: expected})
                    self.assertTrue(pair.is_dir())
                    self.assertFalse((data / 'validation' / 'quarantine' /
                                      f'{smoke_id}.pending').exists())
                finally:
                    release.set()
                future.result(timeout=10)

        restored = Project(self.config, 'restored')
        metadata = retention.Metadata(data)
        manifest = retention.read_pair(metadata, smoke_id)
        self.assertEqual(retention.collect_refs(metadata, {smoke_id: manifest},
                                               roots=[restored.root]), {smoke_id})

    def test_restore_fails_fast_and_cleans_stage_when_admission_is_busy(self):
        smoke_id = 'e' * 32
        archive = self._backup_with_smoke_reference(smoke_id)
        data = self.config.data
        destination = data / 'projects' / 'busy-restore'
        staging = data / 'staging' / 'projects'
        with ThreadPoolExecutor(max_workers=1) as pool:
            with retention.shared_lock(data):
                future = pool.submit(restore, self.config, 'busy-restore', archive)
                with self.assertRaises(Busy):
                    future.result(timeout=5)
        self.assertFalse(destination.exists())
        self.assertEqual(list(staging.glob('.restore-*')), [])

    def test_pending_admission_first_refuses_restore_and_crash_recovers_pair(self):
        smoke_id = 'f' * 32
        archive = self._backup_with_smoke_reference(smoke_id)
        data = self.config.data
        pair = data / 'validation' / 'pairs' / smoke_id
        expected = retention.project_identity(pair)
        original_sync = retention.sync_dir

        def interrupt_after_move(path):
            if Path(path) == pair.parent:
                raise OSError('synthetic crash after pending rename')
            return original_sync(path)

        with patch.object(retention, 'sync_dir', side_effect=interrupt_after_move):
            with self.assertRaises(OSError):
                retention.admit_retirement_candidates(data, {smoke_id: expected})
        pending = data / 'validation' / 'quarantine' / f'{smoke_id}.pending'
        self.assertTrue(pending.is_dir())
        self.assertFalse(pair.exists())
        with self.assertRaises(Denied):
            restore(self.config, 'restored', archive)
        self.assertFalse((data / 'projects' / 'restored').exists())
        self.assertEqual(list((data / 'staging' / 'projects').glob('.restore-*')), [])

        result = retention.run(data, apply=True)
        self.assertTrue(result['complete'])
        self.assertEqual(result['recovered'], [smoke_id])
        self.assertEqual(result['retired'], [])
        self.assertTrue(pair.is_dir())
        self.assertFalse(pending.exists())

    def test_restore_checks_filesystem_before_creation_and_publication(self):
        self.project.set_control(paused=True)
        archive = self.root / 'saved.tar.gz'
        backup(self.project, archive)
        staging = self.config.data / 'staging/projects'
        destination = self.config.data / 'projects/restored'
        original_stat, original_audit = Path.lstat, storage.acceptance.audit
        original_rename = storage.os.rename
        project_publications = []

        def observe_rename(source, target):
            if Path(target) == destination:
                project_publications.append((Path(source), Path(target)))
            return original_rename(source, target)
        for late in (False, True):
            mismatch = not late

            def device(path):
                info = original_stat(path)
                if path == staging and mismatch:
                    return Mock(st_mode=info.st_mode, st_dev=info.st_dev + 1, st_ino=info.st_ino, st_reparse_tag=0, st_file_attributes=0)
                return info

            def audit(stage):
                nonlocal mismatch
                original_audit(stage)
                mismatch = True

            with self.subTest(late=late), patch.object(Path, 'lstat', device), \
                 patch.object(storage.acceptance, 'audit', side_effect=audit), \
                 patch.object(storage.tempfile, 'mkdtemp', wraps=storage.tempfile.mkdtemp) as create, \
                 patch.object(storage.os, 'rename', side_effect=observe_rename):
                with self.assertRaisesRegex(Denied, 'share a filesystem|identity changed'):
                    restore(self.config, 'restored', archive)
                self.assertEqual(create.call_count, int(late))
                self.assertEqual(project_publications, [])
            self.assertEqual(len(list(staging.iterdir())), int(late))
            for leftover in staging.iterdir():
                shutil.rmtree(leftover)
            self.assertFalse((self.config.data / 'projects/restored').exists())


    def test_publication_rejects_replaced_directories_without_cleanup(self):
        self._check_publication_replacement('directory')

    def test_publication_rejects_replaced_symlinks_without_cleanup(self):
        probe = self.root / 'link-probe'
        try:
            probe.symlink_to(self.root, target_is_directory=True)
        except (OSError, NotImplementedError):
            self.skipTest('Directory symlinks unavailable on this platform')
        probe.unlink()
        self._check_publication_replacement('symlink')

    def _check_publication_replacement(self, kind):
        self.project.set_control(paused=True)
        archive = self.root / 'saved.tar.gz'
        backup(self.project, archive)
        data = self.config.data
        staging = data / 'staging/projects'
        original = snapshot_module.Snapshots.publish
        # Pause after the final stage write, before the publication check.
        # Include both staging ancestors and the destination parent; a fresh
        # real directory must be rejected just as strictly as a link.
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
                        future = pool.submit(restore, self.config, 'replaced', archive)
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
                            with patch.object(storage.os, 'rename') as rename, \
                                 patch.object(storage.shutil, 'rmtree', wraps=shutil.rmtree) as remove:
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


    def test_unidentifiable_new_stage_is_not_published_or_removed(self):
        self.project.set_control(paused=True)
        archive = self.root / 'saved.tar.gz'
        backup(self.project, archive)
        staging = self.config.data / 'staging/projects'
        original = Path.lstat

        def unidentified(path):
            info = original(path)
            if path.parent == staging and path.name.startswith('.restore-'):
                return Mock(st_mode=info.st_mode, st_dev=info.st_dev, st_ino=0,
                            st_reparse_tag=0, st_file_attributes=0)
            return info

        with patch.object(Path, 'lstat', unidentified), \
             patch.object(storage.os, 'rename') as rename, \
             patch.object(storage.shutil, 'rmtree', wraps=shutil.rmtree) as remove:
            with self.assertRaises(Denied):
                restore(self.config, 'unidentifiable', archive)
            rename.assert_not_called()
            remove.assert_not_called()
        # Identity could not be established: leave the uncertain stage alone.
        self.assertEqual(len(list(staging.iterdir())), 1)

    def test_roundtrip_preserves_work_item_completion_evidence(self):
        item = self.project.work_items.create(
            idempotency_key="restore", title="Restore durable work", actor="worker")["record"]["work_item"]
        captured = self.project.snapshots.capture_files(self.project.workspace)
        verification = {"passed": True, "code_digest": captured["code_digest"], "run": "run-restore"}
        snapshot = self.project.snapshots.create(
            captured, goal=self.project.goal, state="Verified work item", run="run-restore",
            outcome="done", summary="Completion evidence", verification=verification)
        self.project.snapshots.publish(snapshot)
        bind_delivery(self.project, item["id"], snapshot["id"])
        completed = self.project.work_items.transition(
            item["id"], expected_rev=3, status="done", actor="worker",
            snapshot_id=snapshot["id"])
        self.project.set_control(paused=True)
        archive = self.root / "work-items.tar.gz"
        backup(self.project, archive)
        restore(self.config, "restored", archive)
        restored = Project(self.config, "restored")
        self.assertEqual(restored.work_items.get(item["id"]), completed)
        self.assertTrue((restored.root / "snapshots" / f"{snapshot['id']}.json").is_file())

    def malicious(self, name, kind=None):
        archive = self.root / 'malicious.tar.gz'
        with tarfile.open(archive, 'w:gz') as tar:
            info = tarfile.TarInfo(name)
            if kind:
                info.type = kind
                info.linkname = 'escape'
            else:
                info.size = 3
            tar.addfile(info, None if kind else io.BytesIO(b'bad'))
        return archive

    def test_terminal_archive_roundtrips_and_rejects_legacy_history(self):
        store = self.project.work_items
        item = store.create(idempotency_key="restore-head", title="Terminal head",
                            actor="worker")["record"]["work_item"]
        store.transition(item["id"], expected_rev=1, status="dropped", actor="worker",
                         reason="Terminal head roundtrip")
        # Retired receipt directories are refused at backup time; live terminal
        # state round-trips via the durable work_history queue itself.
        self.project.set_control(paused=True)
        for retired in ("work-item-receipts", "work-item-receipts.backup"):
            (self.project.root / retired).mkdir(parents=True, exist_ok=True)
            with self.assertRaisesRegex(Denied, f"Retired {retired}"):
                backup(self.project, self.root / "heads.tar.gz", verify=True)
            (self.project.root / retired).rmdir()
        archive = self.root / "heads.tar.gz"
        backup(self.project, archive, verify=True)
        with tarfile.open(archive, "r:gz") as saved:
            names = set(saved.getnames())
        self.assertIn("queues/work_history", names)
        self.assertNotIn("work-items", names)
        restore(self.config, "restored", archive)
        restored = Project(self.config, "restored")
        self.assertEqual(restored.work_items.get(item["id"])["status"], "dropped")
        # Queue authority: retired receipt and legacy file-history members are
        # no longer backed up or restored; archives containing them fail closed.
        for legacy_name in ("work-item-receipts", "work-item-receipts.backup/worker/old.json",
                            "work-items", "work-item-events-heads.json",
                            "work-item-events-heads", "work-item-events-index.json"):
            legacy = self.root / "legacy-heads.tar.gz"
            old_heads = canonical({"schema": 1, "heads": {item["id"]: {"id": item["id"]}}})
            with tarfile.open(legacy, "w:gz") as saved:
                info = tarfile.TarInfo(legacy_name)
                info.size = len(old_heads)
                saved.addfile(info, io.BytesIO(old_heads))
            with self.assertRaises(Denied) as error:
                storage.validate_backup_archive(legacy)
            if legacy_name.startswith("work-item-receipts"):
                self.assertIn("Retired " + legacy_name.split("/")[0], str(error.exception))

    def test_refuses_traversal(self):
        with self.assertRaises(Denied):
            restore(self.config, 'restored', self.malicious('../escape'))
        self.assertFalse((self.config.data / 'projects/restored').exists())

    def test_refuses_symlink_and_hardlink(self):
        for kind in (tarfile.SYMTYPE, tarfile.LNKTYPE):
            for name in ('objects/escape', 'role-state/searcher.json'):
                with self.subTest(kind=kind, name=name), self.assertRaises(Denied):
                    restore(self.config, 'restored', self.malicious(name, kind))

    def test_refuses_large_archive(self):
        with self.assertRaises(Denied):
            restore(self.config, 'restored', self.malicious('backup.json'), max_bytes=2)

    def test_restore_rejects_nonpositive_member_budget(self):
        with self.assertRaisesRegex(Denied, "member limit"):
            restore(self.config, "restored", self.root / "unused.tar.gz", max_members=0)
        self.assertFalse((self.config.data / "projects/restored").exists())

    def test_restore_member_count_is_bounded_independently_of_total_bytes(self):
        archive = self.root / 'many-members.tar.gz'
        with tarfile.open(archive, 'w:gz') as saved:
            for name in ('project.toml', 'backup.json'):
                info = tarfile.TarInfo(name)
                info.size = 0
                saved.addfile(info, io.BytesIO())
        with self.assertRaises(Denied):
            restore(self.config, 'restored', archive, max_bytes=1024, max_members=1)
        self.assertFalse((self.config.data / 'projects/restored').exists())

    def test_refuses_unexpected_top_level(self):
        with self.assertRaises(Denied):
            restore(self.config, 'restored', self.malicious('workspace/exploit'))
