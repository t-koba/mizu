import gzip
import io
import shutil
from pathlib import Path
import tarfile
import uuid
from unittest.mock import Mock, patch
from support import Fixture, bind_delivery
from mizu.errors import Denied, LimitExceeded
from mizu.project import Project
from mizu.storage import backup, prune, restore
from mizu import storage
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
        self.addCleanup(restored.close)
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
        self.addCleanup(restored.close)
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
        self.addCleanup(restored_again.close)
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
        self.addCleanup(restored.close)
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

    def test_preflight_discards_stage_on_invalid_member(self):
        content = b'{}'
        archive = self.root / 'saved.tar.gz'
        with tarfile.open(archive, 'w:gz') as tar:
            info = tarfile.TarInfo('sessions/worker/weird/a\\b.json')
            info.size = len(content)
            tar.addfile(info, io.BytesIO(content))
        projects = set((self.config.data / 'projects').iterdir())
        with self.assertRaisesRegex(Denied, 'Invalid relative path'):
            storage.preflight_restore_archive(self.config, archive)
        self.assertEqual(set((self.config.data / 'projects').iterdir()), projects)
        self.assertEqual(list((self.config.data / 'staging/projects').glob('.restore-*')), [])

    def test_backup_refuses_unreadable_recovery_record(self):
        from mizu_development.work_notices import INTENT_NAME, INTENT_MAX_BYTES

        self.project.set_control(paused=True)
        (self.project.root / INTENT_NAME).write_bytes(b'x' * (INTENT_MAX_BYTES + 1))
        with self.assertRaises(LimitExceeded):
            backup(self.project, self.root / 'saved.tar.gz')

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
        self.assertEqual(new_locks,
                         {self.config.data / 'locks' / 'init-restore-preflight.lock'})
        restored = restore(self.config, 'restored', archive)
        self.assertEqual(restored['checkpoint'], saved['checkpoint'])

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

            def audit(stage, **kwargs):
                nonlocal mismatch
                original_audit(stage, **kwargs)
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
        self.project.set_control(paused=True)
        archive = self.root / 'saved.tar.gz'
        backup(self.project, archive)
        self.project.close()
        self._check_publication_replacement(
            'directory', lambda: restore(self.config, 'replaced', archive))

    def test_publication_rejects_replaced_symlinks_without_cleanup(self):
        probe = self.root / 'link-probe'
        try:
            probe.symlink_to(self.root, target_is_directory=True)
        except (OSError, NotImplementedError):
            self.skipTest('Directory symlinks unavailable on this platform')
        probe.unlink()
        self.project.set_control(paused=True)
        archive = self.root / 'saved.tar.gz'
        backup(self.project, archive)
        self.project.close()
        self._check_publication_replacement(
            'symlink', lambda: restore(self.config, 'replaced', archive))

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
        self.addCleanup(restored.close)
        self.assertEqual(restored.work_items.get(item["id"]), completed)
        self.assertTrue((restored.root / "snapshots" / f"{snapshot['id']}.json").is_file())

    def test_unresolved_ownership_prevents_open_and_backup(self):
        self.project.set_control(paused=True)
        (self.project.root / "smoke-ownership.json").touch()
        with self.assertRaises(Denied):
            Project(self.config, self.project.name)
        with self.assertRaises(Denied):
            backup(self.project, self.root / "frozen.tar.gz")

    def test_restore_refuses_unconverted_work_history_before_publication(self):
        from support import corrupt_history_record
        item = self.project.work_items.create(
            idempotency_key="old", title="Old record", actor="worker")["record"]["work_item"]
        corrupt_history_record(self.project, item["id"], 1, lambda record: {
            **record, "work_item": {**item, "smoke_refs": ["a" * 32]}})
        self.project.set_control(paused=True)
        archive = self.root / "old.tar.gz"
        backup(self.project, archive)
        with self.assertRaisesRegex(Denied, "seed fields"):
            restore(self.config, "restored", archive)
        self.assertFalse((self.project.root.parent / "restored").exists())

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
        self.addCleanup(restored.close)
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
                storage.preflight_restore_archive(self.config, legacy)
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

    def test_restore_requires_an_intact_archive_through_the_gzip_trailer(self):
        self.project.set_control(paused=True)
        archive = self.root / 'saved.tar.gz'
        backup(self.project, archive)
        data = archive.read_bytes()
        bad_crc = data[:-8] + bytes([data[-8] ^ 1]) + data[-7:]
        for damaged in (bad_crc, data[:-1], data + gzip.compress(b'hidden')):
            archive.write_bytes(damaged)
            with self.assertRaises(Denied):
                restore(self.config, 'restored', archive)
            self.assertFalse((self.config.data / 'projects/restored').exists())

    def test_restore_bounds_metadata_before_the_first_payload(self):
        archive = self.root / 'large-pax.tar.gz'
        with tarfile.open(archive, 'w:gz', format=tarfile.PAX_FORMAT) as saved:
            member = tarfile.TarInfo('backup.json')
            member.pax_headers = {'comment': 'a' * 262144}
            saved.addfile(member)
        with self.assertRaisesRegex(Denied, 'framing'):
            storage.preflight_restore_archive(self.config, archive)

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
