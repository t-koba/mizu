"""Check-job index: rebuild equality, crash repair, release, audit and indexed readers."""
import contextlib
import dataclasses
import os
import sqlite3
import threading
import unittest
from unittest.mock import patch

from support import Fixture, forget_ledger
from test_check_jobs import FakeSandbox
from mizu import acceptance, check_job_index, check_jobs, ledger, platform
from mizu.errors import Denied
from mizu.fs import FileChanged, lock, write_json


def rows(root):
    with contextlib.closing(sqlite3.connect(root / ledger.NAME)) as db, db:
        return (db.execute("SELECT * FROM check_jobs ORDER BY id").fetchall(),
                db.execute("SELECT key FROM intents WHERE domain='check_jobs'").fetchall())


class CheckJobIndexTests(Fixture):
    def setUp(self):
        super().setUp()
        self.config = dataclasses.replace(
            self.config, roles={k: dataclasses.replace(v, capabilities=(*v.capabilities, 'check_job'))
                                for k, v in self.config.roles.items()})
        self.project.config = self.config
        FakeSandbox.calls = []

    def queue(self, script='one', role='worker'):
        return check_jobs.submit(self.context(role), script, kind='experiment')

    def run_all(self):
        while check_jobs.run_one(self.project, threading.Event(), sandbox_factory=FakeSandbox)['status'] \
                not in ('idle', 'deferred'):
            pass

    def build(self):
        with self.project.ledger.read('check_jobs', locked=True):
            pass
        return rows(self.project.root)

    def test_rebuild_equals_incremental_rows_through_a_job_lifecycle(self):
        first, second = self.queue('one'), self.queue('two', 'reviewer')
        self.project.set_control(paused=False)
        self.run_all()
        check_jobs.acknowledge(self.project, 'worker', [first['id']])
        expected = self.build()
        self.assertEqual(expected[1], [])
        forget_ledger(self.project.root)
        self.assertEqual(self.build(), expected)
        self.assertEqual(len(expected[0]), 2)
        self.assertTrue(self.project.work_items.audit()['check_jobs']['consistent'])

    def test_crash_between_file_and_row_is_repaired_by_the_next_locked_use(self):
        job = self.queue()
        self.build()
        original, calls = ledger.Ledger._repair, []

        def crash_on_replay(self, db, names, *, recover):
            calls.append(names)
            if len(calls) == 2:  # The first is the preparation before the intent exists.
                raise RuntimeError('crash')
            return original(self, db, names, recover=recover)

        with patch.object(ledger.Ledger, '_repair', crash_on_replay):
            with self.assertRaises(RuntimeError):
                with lock(self.project.root / 'locks/check-jobs.lock'):
                    acceptance.write_job(self.project, job['id'], {**check_jobs.raw_read(self.project, job['id']),
                                                                   'acknowledged': True})
        self.assertEqual(len(rows(self.project.root)[1]), 1)
        # A reader already sees the committed file through a private replay.
        self.assertTrue(acceptance.discover(self.project)[0][job['id']]['acknowledged'])
        self.build()
        self.assertEqual(rows(self.project.root)[1], [])

    def test_completion_changes_carry_creation_time_through_rebuild(self):
        job = self.queue()
        self.project.set_control(paused=False)
        self.run_all()
        with self.project.ledger.read('check_jobs', locked=False) as db:
            created = db.execute('SELECT created_at FROM check_jobs WHERE id=?',
                                 (job['id'],)).fetchone()[0]
            changes = db.execute('SELECT seq, role, job_id, created_at '
                                 'FROM check_completion_changes').fetchall()
            schema = db.execute("SELECT value FROM meta WHERE key='check_jobs.schema'").fetchone()[0]
        self.assertEqual(schema, check_job_index.CHECK_JOBS.schema)
        self.assertEqual(changes, [(1, 'worker', job['id'], created)])
        expected = self.project.ledger.snapshot('check_jobs')
        forget_ledger(self.project.root)
        self.build()
        with self.project.ledger.read('check_jobs', locked=False) as db:
            rebuilt = db.execute('SELECT seq, role, job_id, created_at '
                                 'FROM check_completion_changes').fetchall()
            indexes = {row[0] for row in db.execute(
                "SELECT name FROM sqlite_master WHERE type='index'")}
        self.assertEqual(rebuilt, changes)
        self.assertNotIn('check_completion_changes_created', indexes)
        self.assertEqual(self.project.ledger.snapshot('check_jobs'), expected)

    def test_rebuild_changes_generation_without_changing_the_snapshot(self):
        job = self.queue()
        self.project.set_control(paused=False)
        self.run_all()
        expected = self.project.ledger.snapshot('check_jobs')
        with self.project.ledger.read('check_jobs', locked=False) as db:
            first = ledger.generation(db, 'check_jobs')
        self.assertEqual(len(first), 32)
        self.project.ledger.rebuild('check_jobs')
        with self.project.ledger.read('check_jobs', locked=False) as db:
            second = ledger.generation(db, 'check_jobs')
        self.assertNotEqual(first, second)
        self.assertEqual(len(second), 32)
        self.assertEqual(self.project.ledger.snapshot('check_jobs'), expected)
        self.assertEqual(acceptance.discover(self.project)[0][job['id']]['status'], 'completed')

    def test_release_removes_the_row_with_the_directory(self):
        job = self.queue()
        self.build()
        record = check_jobs.raw_read(self.project, job['id'])
        with lock(self.project.root / 'locks/check-jobs.lock'):
            acceptance.write_job(self.project, job['id'], {**record, 'status': 'cancelled', 'acknowledged': True})
            self.project.set_control(paused=False)
            check_jobs._release_locked(self.project, [job['id']])
        self.assertEqual(rows(self.project.root)[0], [])

    def test_invalid_records_are_rows_the_audit_reports(self):
        job = self.queue()
        self.build()
        path = check_jobs.root(self.project) / job['id'] / 'job.json'
        original = path.read_bytes()
        path.write_text('{')
        result = self.project.work_items.audit()['check_jobs']
        self.assertEqual((result['consistent'], result['divergent']), (False, [job['id']]))
        forget_ledger(self.project.root)
        self.assertEqual(acceptance.discover(self.project)[1], {job['id']: 'job_json'})
        self.assertEqual(self.project.work_items.audit()['check_jobs']['corrupt'][0]['error'], 'job_json')
        path.write_bytes(original)
        self.assertTrue(self.project.work_items.audit(repair=True)['check_jobs']['repaired'] or
                        self.project.work_items.audit()['check_jobs']['consistent'])

    def test_wait_references_rebuild_and_clear_without_directory_scan(self):
        job = self.queue()
        check_jobs.set_wait(self.project, 'worker', job['id'])
        expected = self.project.ledger.snapshot('check_jobs')
        forget_ledger(self.project.root)
        self.build()
        self.assertEqual(self.project.ledger.snapshot('check_jobs'), expected)
        self.assertTrue(self.project.work_items.audit()['check_jobs']['consistent'])
        check_jobs.clear_wait(self.project, 'worker')
        self.assertNotIn('worker.wait.json', self.project.ledger.snapshot('check_jobs')[1])
        record = check_jobs.raw_read(self.project, job['id'])
        with lock(self.project.root / 'locks/check-jobs.lock'):
            acceptance.write_job(self.project, job['id'], {**record, 'status': 'cancelled', 'acknowledged': True})
            original = type(self.project.root).iterdir
            def selected_only(path):
                if path == check_jobs.root(self.project):
                    raise AssertionError('broad check-job scan')
                return original(path)
            with patch.object(type(self.project.root), 'iterdir', selected_only):
                check_jobs._release_locked(self.project, [job['id']])
        self.assertEqual(rows(self.project.root)[0], [])

    def test_completion_cleanup_is_keyed_and_skips_states_without_a_row(self):
        job = self.queue()
        self.build()
        with self.project.ledger.read('check_jobs', locked=False) as db:
            plan = db.execute(
                "EXPLAIN QUERY PLAN DELETE FROM check_completion_changes WHERE job_id=?",
                (job['id'],)).fetchall()
            self.assertTrue(any('check_completion_changes_job' in row[3] for row in plan), plan)

            class RecordingDB:
                def __init__(self, connection):
                    self.connection, self.sql = connection, []

                def execute(self, statement, parameters=()):
                    self.sql.append(statement)
                    return self.connection.execute(statement, parameters)

            entry = db.execute("SELECT * FROM check_jobs WHERE id=?", (job['id'],)).fetchone()
            recording = RecordingDB(db)
            check_job_index.CHECK_JOBS.replace(recording, job['id'], [entry])
            self.assertFalse([statement for statement in recording.sql
                              if statement.startswith('DELETE FROM check_completion_changes')])

        # Releasing a job that did have a completion row still deletes by key.
        self.project.set_control(paused=False)
        self.run_all()
        self.build()
        with self.project.ledger.read('check_jobs', locked=True) as db:
            before = db.execute(
                "SELECT COUNT(*) FROM check_completion_changes WHERE job_id=?",
                (job['id'],)).fetchone()[0]
            recording = RecordingDB(db)
            check_job_index.CHECK_JOBS.replace(recording, job['id'], [])
            after = db.execute(
                "SELECT COUNT(*) FROM check_completion_changes WHERE job_id=?",
                (job['id'],)).fetchone()[0]
            self.assertTrue([statement for statement in recording.sql
                             if statement.startswith('DELETE FROM check_completion_changes')])
        self.assertEqual((before, after), (1, 0))

    @unittest.skipUnless(platform.HAS_OPENAT and platform.HAS_DIR_FD, 'requires pinned open')
    def test_replacement_between_open_and_first_stat_is_advisory_only(self):
        key = self.queue()['id']
        path = check_jobs.root(self.project) / key / 'job.json'
        source = check_job_index.CheckJobSource(self.project)
        original = os.open

        def racing_open(name, *args, **kwargs):
            fd = original(name, *args, **kwargs)
            if name == path.name:
                replacement = path.with_suffix('.tmp')
                replacement.write_bytes(path.read_bytes())
                replacement.replace(path)
            return fd

        with patch('os.open', racing_open):
            self.assertEqual(source.ledger_item(key, None, recover=False), [])
            with self.assertRaises(FileChanged):
                source.ledger_item(key, None, recover=True)
        self.assertEqual(source.ledger_item(key, None, recover=True)[0][0], key)
        os.link(path, path.with_suffix('.link'))
        with self.assertRaisesRegex(Denied, 'non-hardlinked'):
            source.ledger_item(key, None, recover=False)

    def test_read_only_intent_replay_omits_unstable_job_while_durable_replay_fails(self):
        job, stable = self.queue(), self.queue('two', 'reviewer')
        self.build()
        with contextlib.closing(sqlite3.connect(self.project.root / ledger.NAME)) as db, db:
            db.execute("INSERT OR REPLACE INTO intents(domain, key, hint) "
                       "VALUES ('check_jobs', ?, NULL)", (job['id'],))
        original = acceptance.read_job

        def unstable(project, job_id):
            if job_id == job['id']:
                raise FileChanged()
            return original(project, job_id)

        with patch('mizu.acceptance.read_job', side_effect=unstable):
            with self.project.ledger.read('check_jobs', locked=False) as db:
                ids = {row[0] for row in db.execute('SELECT id FROM check_jobs')}
            self.assertEqual(ids, {stable['id']})
            with self.assertRaises(Denied):
                with self.project.ledger.read('check_jobs', locked=True):
                    pass
        self.assertIn((job['id'],), rows(self.project.root)[1])  # Intent still pending.

    def test_read_only_rebuild_omits_unstable_job_while_audit_fails_closed(self):
        job = self.queue()
        self.build()
        forget_ledger(self.project.root)
        with patch('mizu.acceptance.read_job',
                   side_effect=FileChanged()):
            with self.project.ledger.read('check_jobs', locked=False) as db:
                self.assertEqual(db.execute('SELECT id FROM check_jobs WHERE id=?',
                                            (job['id'],)).fetchall(), [])
            with self.assertRaises(Denied):
                with self.project.ledger.read('check_jobs', locked=True):
                    pass
            with self.assertRaises(Denied):
                self.project.work_items.audit()

    def test_read_only_replay_keeps_unsafe_denial_fatal(self):
        job = self.queue()
        self.build()
        forget_ledger(self.project.root)
        original = acceptance.read_job

        def unsafe(project, job_id):
            if job_id == job['id']:
                raise Denied('unsafe shared path')
            return original(project, job_id)

        with patch('mizu.acceptance.read_job', side_effect=unsafe):
            with self.assertRaisesRegex(Denied, 'unsafe shared path'):
                with self.project.ledger.read('check_jobs', locked=False) as db:
                    db.execute('SELECT id FROM check_jobs').fetchall()

    def test_wake_readiness_reads_columns_not_files(self):
        job = self.queue()
        self.project.set_control(paused=False)
        self.run_all()
        self.build()
        with patch('mizu.acceptance.read_job', side_effect=AssertionError('record read')):
            self.assertTrue(check_jobs.wake_ready(self.project, 'worker'))
            self.assertFalse(check_jobs.wake_ready(self.project, 'reviewer'))
        check_jobs.acknowledge(self.project, 'worker', [job['id']])
        self.assertFalse(check_jobs.wake_ready(self.project, 'worker'))


if __name__ == '__main__':
    unittest.main()
