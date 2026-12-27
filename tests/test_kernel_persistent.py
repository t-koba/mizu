"""Declared persistent directories: identity facts, access, liveness and config."""
import copy
import dataclasses
import os
import subprocess
import sys
import tempfile
import tomllib
import unittest
from contextlib import nullcontext
from pathlib import Path
from unittest.mock import patch

from support import Fixture, ROOT
from mizu import fs
from mizu.config import load
from mizu.errors import Busy, ConfigError, Denied
from mizu.fs import canonical, digest
from mizu.kernel import (MountRule, PersistentAccess, PersistentDirectory, access_persistent,
                         identity_for, mount_mode, parse_persistent,
                         remove_unreferenced_instance, unreferenced)

DECLARATIONS = tomllib.loads('''
[persistent.artifact]
identity_from = ["tier", "stage"]
mounts = [
    {mode = "ro", when = {tier = "shared"}},
    {mode = "rw", when = {tier = "local", stage = "active"}},
]

[persistent.fixed]
identity_value = "fixed-identity"
mounts = [{mode = "ro", when = {tier = "shared"}}]
''')["persistent"]


class PersistentDeclarations(unittest.TestCase):
    def test_valid_declarations_are_immutable(self):
        declarations = parse_persistent(DECLARATIONS)
        self.assertEqual(set(declarations), {"artifact", "fixed"})
        artifact = declarations["artifact"]
        self.assertEqual(artifact.name, "artifact")
        self.assertEqual(artifact.identity_from, ("tier", "stage"))
        self.assertIsNone(artifact.identity_value)
        self.assertEqual(tuple(rule.mode for rule in artifact.mounts), ("ro", "rw"))
        self.assertEqual(dict(artifact.mounts[0].when), {"tier": "shared"})
        self.assertEqual(dict(artifact.mounts[1].when),
                         {"tier": "local", "stage": "active"})
        self.assertEqual(declarations["fixed"].identity_from, ())
        self.assertEqual(declarations["fixed"].identity_value, "fixed-identity")
        with self.assertRaises(TypeError):
            declarations["artifact"] = artifact
        with self.assertRaises(TypeError):
            artifact.mounts[0].when["tier"] = "other"
        with self.assertRaises(dataclasses.FrozenInstanceError):
            artifact.name = "other"

    def test_invalid_declarations_fail_closed(self):
        bad_mode = copy.deepcopy(DECLARATIONS)
        bad_mode["artifact"]["mounts"][0]["mode"] = "link"
        bad_identity = copy.deepcopy(DECLARATIONS)
        bad_identity["artifact"]["identity_from"] = ["tier", ""]
        bad_when = copy.deepcopy(DECLARATIONS)
        bad_when["artifact"]["mounts"][0]["when"] = ["tier"]
        bad_value = copy.deepcopy(DECLARATIONS)
        bad_value["artifact"]["identity_value"] = "line\nbreak"
        mixed_identity = copy.deepcopy(DECLARATIONS)
        mixed_identity["artifact"]["identity_value"] = "fixed"
        no_identity = {"artifact": {"mounts": []}}
        unknown = copy.deepcopy(DECLARATIONS)
        unknown["artifact"]["extra"] = 1
        cases = [
            (None, "persistent must be a table"),
            (unknown, "Unknown keys"),
            (bad_mode, "mode must be"),
            (bad_identity, "identity_from"),
            (bad_when, "when must be a table"),
            (bad_value, "identity_value"),
            (mixed_identity, "cannot combine identity_from with identity_value"),
            (no_identity, "requires identity_from or identity_value"),
        ]
        for raw, message in cases:
            with self.subTest(raw=raw), self.assertRaisesRegex(ConfigError, message):
                parse_persistent(raw)

    def test_one_bad_declaration_refuses_the_whole_set(self):
        raw = copy.deepcopy(DECLARATIONS)
        raw["broken"] = {"identity_from": ["tier"], "mounts": [{"mode": "link", "when": {}}]}
        with self.assertRaisesRegex(ConfigError, "persistent.broken.mounts"):
            parse_persistent(raw)

    def test_bounds_are_exact(self):
        declaration = {"identity_from": ["tier"], "mounts": []}
        self.assertEqual(len(parse_persistent({f"dir{n}": declaration for n in range(64)})), 64)
        with self.assertRaisesRegex(ConfigError, "more than 64"):
            parse_persistent({f"dir{n}": declaration for n in range(65)})
        many = {"identity_from": [f"fact{n}" for n in range(33)], "mounts": []}
        with self.assertRaisesRegex(ConfigError, "at most 32"):
            parse_persistent({"artifact": many})
        long_value = {"identity_from": ["tier"], "identity_value": "x" * 256, "mounts": []}
        with self.assertRaisesRegex(ConfigError, "at most 255"):
            parse_persistent({"artifact": long_value})


class IdentityFacts(unittest.TestCase):
    def setUp(self):
        self.declaration = parse_persistent(DECLARATIONS)["artifact"]
        self.facts = {"tier": "shared", "stage": "active", "note": "one"}
        self.expected = digest(canonical({"tier": "shared", "stage": "active"}))

    def test_digest_uses_only_selected_facts(self):
        self.assertEqual(identity_for(self.declaration, self.facts), self.expected)
        self.assertEqual(identity_for(self.declaration, {**self.facts, "note": "two"}),
                         self.expected)
        self.assertEqual(identity_for(self.declaration,
                                      {"stage": "active", "tier": "shared"}), self.expected)
        self.assertNotEqual(identity_for(self.declaration,
                                         {**self.facts, "stage": "idle"}), self.expected)
        self.assertEqual(len(self.expected), 64)

    def test_mtime_changes_identity_only_when_selected(self):
        from mizu.kernel.directory_digest import directory_digest

        def fingerprint(timestamps):
            return directory_digest(root, "inputs", ("data",), max_entries=2,
                                    max_bytes=3, include_mtime=timestamps)

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "inputs/data/file"
            source.parent.mkdir(parents=True)
            source.write_bytes(b"one")
            content, timed = fingerprint(False), fingerprint(True)
            os.utime(source, (1700000000, 1700000000))
            self.assertEqual(fingerprint(False), content)
            self.assertNotEqual(fingerprint(True), timed)
            source.write_bytes(b"two")
            self.assertNotEqual(fingerprint(False), content)

    def test_override_returns_configured_literal(self):
        declaration = parse_persistent(DECLARATIONS)["fixed"]
        self.assertEqual(identity_for(declaration, None), "fixed-identity")

    def test_runtime_identity_sources_are_exclusive_and_bounded(self):
        with self.assertRaisesRegex(Denied, "cannot be combined"):
            identity_for(dataclasses.replace(self.declaration, identity_value="fixed"), self.facts)
        with self.assertRaisesRegex(Denied, "nonempty bounded tuple"):
            identity_for(dataclasses.replace(self.declaration, identity_from=()), self.facts)
        literal = parse_persistent(DECLARATIONS)["fixed"]
        with self.assertRaisesRegex(Denied, "empty identity_from tuple"):
            identity_for(dataclasses.replace(literal, identity_from=[]), None)
        with self.assertRaisesRegex(Denied, "duplicates"):
            identity_for(dataclasses.replace(self.declaration, identity_from=("tier", "tier")),
                         self.facts)

    def test_missing_or_malformed_facts_fail_closed(self):
        with self.assertRaisesRegex(Denied, "stage"):
            identity_for(self.declaration, {"tier": "shared"})
        for invalid in ("line\nbreak", "\ud800"):
            with self.assertRaisesRegex(Denied, "stage"):
                identity_for(self.declaration, {"tier": "shared", "stage": invalid})
        with self.assertRaisesRegex(Denied, "facts must be a table"):
            identity_for(self.declaration, None)


class MountRules(unittest.TestCase):
    def setUp(self):
        self.declaration = parse_persistent(DECLARATIONS)["artifact"]

    def test_ordered_first_match_ro_rw_and_none(self):
        self.assertEqual(mount_mode(self.declaration, {"tier": "shared"}), "ro")
        self.assertEqual(mount_mode(self.declaration, {"tier": "local", "stage": "active"}),
                         "rw")
        self.assertIsNone(mount_mode(self.declaration, {"tier": "local", "stage": "idle"}))
        self.assertIsNone(mount_mode(self.declaration, {}))
        overlapping = dataclasses.replace(self.declaration, mounts=(
            self.declaration.mounts[0], MountRule("rw", {"tier": "shared"})))
        self.assertEqual(mount_mode(overlapping, {"tier": "shared", "stage": "active"}), "ro")

    def test_non_mapping_facts_fail_closed(self):
        with self.assertRaisesRegex(Denied, "facts must be a table"):
            mount_mode(self.declaration, ["tier"])


class Access(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="mizu-persistent-")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name) / "state"
        self.declaration = PersistentDirectory("example", (), "../literal/雪", (
            MountRule("ro", {"use": "ro"}), MountRule("rw", {"use": "rw"})))

    def access(self, mode, *, declaration=None):
        return access_persistent(self.root, declaration or self.declaration, {}, {"use": mode},
                                 blocking=False)

    def complete(self):
        with self.access("rw") as writer:
            writer.commit()
        return writer.path

    def assert_read_denied(self):
        with self.assertRaises(Denied), self.access("ro"):
            self.fail("read-only access should not yield")

    def test_no_match_does_not_require_identity_facts_or_touch_storage(self):
        declaration = parse_persistent(DECLARATIONS)["artifact"]
        with self.access("none", declaration=declaration) as access:
            self.assertIsNone(access)
        self.assertFalse(self.root.exists())

    def test_commit_is_published_only_on_normal_exit(self):
        with self.access("rw") as writer:
            self.assertIsInstance(writer, PersistentAccess)
            self.assertEqual((writer.identity, writer.mode, writer.was_complete),
                             (self.declaration.identity_value, "rw", False))
            key = digest(writer.identity.encode("utf-8"))
            self.assertEqual(writer.path, self.root / "state-example" / key / "data")
            marker = writer.path.parent / "status.json"
            self.assertEqual(list(writer.path.iterdir()), [])
            (writer.path / "payload").write_text("result")
            writer.commit()
            self.assertEqual(marker.read_bytes(),
                             canonical({"identity": writer.identity, "status": "incomplete"}))
        with self.access("ro") as reader:
            self.assertEqual((reader.path, reader.identity, reader.mode, reader.was_complete),
                             (writer.path, writer.identity, "ro", True))
            self.assertEqual((reader.path / "payload").read_text(), "result")
            with self.assertRaises(Denied):
                reader.commit()
        with self.assertRaisesRegex(Denied, "no longer active"):
            writer.commit()

    def test_uncommitted_exit_and_exception_after_commit_leave_incomplete_data(self):
        for interrupted in (False, True):
            with self.subTest(interrupted=interrupted):
                self.complete()
                outcome = self.assertRaisesRegex(RuntimeError, "writer failed") if interrupted else nullcontext()
                with outcome, self.access("rw") as writer:
                    self.assertTrue(writer.was_complete)
                    (writer.path / "payload").write_text("partial")
                    if interrupted:
                        writer.commit()
                        raise RuntimeError("writer failed")
                self.assert_read_denied()
                with self.access("rw") as recovery:
                    self.assertFalse(recovery.was_complete)
                    self.assertEqual((recovery.path / "payload").read_text(), "partial")

    def test_read_only_refuses_missing_or_unproven_state(self):
        self.assert_read_denied()
        self.assertFalse(self.root.exists())
        path = self.complete()
        marker = path.parent / "status.json"
        complete = marker.read_bytes()
        marker.unlink()
        # Command data cannot substitute for the host-owned marker.
        forged = path / marker.name
        forged.write_bytes(complete)
        self.assert_read_denied()
        self.assertFalse(marker.exists())
        forged.unlink()
        for record in (canonical({"identity": "another", "status": "complete"}),
                       b"broken JSON", complete + b" " * 4096):
            with self.subTest(record_size=len(record)):
                marker.write_bytes(record)
                self.assert_read_denied()
        marker.write_bytes(complete)
        path.rmdir()
        self.assert_read_denied()
        self.assertFalse(path.exists())

    def test_missing_data_is_not_recreated_before_stale_marker_is_invalidated(self):
        path = self.complete()
        path.rmdir()
        with patch("mizu.fs.safe_write", side_effect=OSError("write failed")):
            with self.assertRaisesRegex(OSError, "write failed"), self.access("rw"):
                self.fail("writer admitted without invalidating the old marker")
        self.assert_read_denied()
        self.assertFalse(path.exists())
        with self.access("rw") as writer:
            self.assertFalse(writer.was_complete)
            self.assertTrue(writer.path.is_dir())

    def test_regular_file_cannot_be_used_as_data_directory(self):
        path = self.complete()
        path.rmdir()
        path.touch()
        self.assert_read_denied()
        with self.assertRaises(Denied), self.access("rw"):
            self.fail("writer admitted into a non-directory")

    def test_symlink_cannot_be_used_as_data_directory(self):
        path = self.complete()
        path.rmdir()
        target = self.root.parent / "elsewhere"
        target.mkdir()
        try:
            path.symlink_to(target, target_is_directory=True)
        except (NotImplementedError, OSError) as exc:
            self.skipTest(f"directory symlinks unavailable: {exc}")
        self.assert_read_denied()
        with self.assertRaises(Denied), self.access("rw"):
            self.fail("writer admitted into a symlinked directory")

    def test_readers_share_and_exclude_writers_across_identities(self):
        self.complete()
        other = dataclasses.replace(self.declaration, identity_value="other")
        with self.access("ro") as first, self.access("ro") as second:
            self.assertEqual(first.path, second.path)
            with self.assertRaises(Busy), self.access("rw", declaration=other):
                self.fail("writer bypassed the declaration-wide lock")
        with self.access("rw", declaration=other) as writer:
            self.assertNotEqual(first.path, writer.path)
            with self.assertRaises(Busy), self.access("ro"):
                self.fail("reader bypassed the declaration-wide lock")
            writer.commit()
        with self.access("ro", declaration=other) as reader:
            self.assertEqual(reader.path, writer.path)

    def test_remove_one_instance_only_after_reference_check_under_exclusive_lock(self):
        old_path = self.complete()
        old = (self.declaration.name, self.declaration.identity_value)
        other = dataclasses.replace(self.declaration, identity_value="other")
        guard = self.root / "state-example" / "access.lock"
        calls = []

        def still_referenced(name, identity):
            self.assertEqual((name, identity), old)
            self.assertTrue(fs.held(guard))
            calls.append((name, identity))
            return True

        def no_longer_referenced(name, identity):
            self.assertEqual((name, identity), old)
            self.assertTrue(fs.held(guard))
            calls.append((name, identity))
            return False

        with self.access("rw", declaration=other) as writer:
            new_path = writer.path
            writer.commit()
            self.assertFalse(remove_unreferenced_instance(self.root, old, still_referenced,
                                                          blocking=False))
            self.assertTrue(old_path.parent.is_dir())
            self.assertTrue(remove_unreferenced_instance(self.root, old, no_longer_referenced,
                                                         blocking=False))
            self.assertFalse(old_path.parent.exists())

        self.assertEqual(calls, [old, old])
        self.assertTrue(new_path.parent.is_dir())
        with self.access("ro", declaration=other):
            pass
        with self.assertRaises(Denied), self.access("ro"):
            self.fail("removed instance remained mountable")

    def test_invalid_reference_answer_fails_before_revoking_completion(self):
        path = self.complete()
        marker = path.parent / "status.json"
        candidate = (self.declaration.name, self.declaration.identity_value)
        with self.assertRaises(Denied):
            remove_unreferenced_instance(self.root, candidate, lambda *_: 1,
                                         blocking=False)
        self.assertIn(b'"complete"', marker.read_bytes())
        with self.access("ro"):
            pass

    def test_remove_is_idempotent_and_does_not_create_missing_state(self):
        calls = []
        for _ in range(2):
            self.assertFalse(remove_unreferenced_instance(
                self.root, ("example", "missing"),
                lambda name, identity: calls.append((name, identity)) or False))
            self.assertFalse(self.root.exists())
        self.assertEqual(calls, [])

    def test_removal_waits_for_shared_access_and_incomplete_marker_blocks_partial_delete(self):
        path = self.complete()
        candidate = (self.declaration.name, self.declaration.identity_value)
        marker = path.parent / "status.json"
        with self.access("ro"):
            with self.assertRaises(Busy):
                remove_unreferenced_instance(self.root, candidate, lambda *_: False,
                                             blocking=False)
        self.assertIn(b'"complete"', marker.read_bytes())
        with patch("mizu.kernel.persistence.shutil.rmtree", side_effect=OSError("delete failed")):
            with self.assertRaisesRegex(OSError, "delete failed"):
                remove_unreferenced_instance(self.root, candidate, lambda *_: False,
                                             blocking=False)
        self.assertIn(b'"incomplete"', marker.read_bytes())
        self.assert_read_denied()
        self.assertTrue(remove_unreferenced_instance(self.root, candidate, lambda *_: False,
                                                     blocking=False))
        self.assertFalse(path.parent.exists())
        self.assertFalse(remove_unreferenced_instance(
            self.root, candidate, lambda *_: self.fail("absent instance was queried"),
            blocking=False))

    def test_removal_does_not_follow_symlinks_inside_data(self):
        path = self.complete()
        outside = self.root.parent / "outside-persistent-target"
        outside.mkdir()
        link = path / "linked-directory"
        try:
            link.symlink_to(outside, target_is_directory=True)
        except (NotImplementedError, OSError) as exc:
            self.skipTest(f"directory symlinks unavailable: {exc}")
        self.assertTrue(remove_unreferenced_instance(
            self.root, (self.declaration.name, self.declaration.identity_value),
            lambda *_: False, blocking=False))
        self.assertFalse(path.parent.exists())
        self.assertTrue(outside.is_dir())
        self.assertFalse(link.exists())

    def test_process_exit_without_cleanup_leaves_recoverable_incomplete_data(self):
        path = self.complete()
        script = """
import os
import sys
from pathlib import Path
from mizu.kernel import MountRule, PersistentDirectory, access_persistent

declaration = PersistentDirectory("example", (), sys.argv[2], (MountRule("rw", {}),))
with access_persistent(Path(sys.argv[1]), declaration, {}, {}, blocking=False) as writer:
    assert writer.was_complete
    (writer.path / "payload").write_text("interrupted")
    writer.commit()
    os._exit(23)
"""
        child = subprocess.run(
            [sys.executable, "-c", script, str(self.root), self.declaration.identity_value],
            env={**os.environ, "PYTHONPATH": str(ROOT / "src")}, capture_output=True, timeout=10)
        self.assertEqual(child.returncode, 23, child.stderr.decode(errors="replace"))
        self.assert_read_denied()
        with self.access("rw") as recovery:
            self.assertEqual(recovery.path, path)
            self.assertFalse(recovery.was_complete)
            self.assertEqual((path / "payload").read_text(), "interrupted")
            recovery.commit()
        with self.access("ro") as reader:
            self.assertTrue(reader.was_complete)


class Liveness(unittest.TestCase):
    def test_shared_identity_lives_while_any_referrer_remains(self):
        shared = ("artifact", "digest-a")
        instances = [shared, ("artifact", "digest-b"), ("fixed", "digest-c")]
        self.assertEqual(unreferenced(instances, [("artifact", "digest-a")]),
                         frozenset({("artifact", "digest-b"), ("fixed", "digest-c")}))
        self.assertEqual(unreferenced(instances, [("fixed", "digest-a")]), frozenset(instances))

    def test_removal_works_past_total_instance_count(self):
        # Liveness is not capped by how much exists: the directories that most
        # need removal are those left once a total-reachability limit trips.
        stale = ("artifact", "stale-digest")
        instances = [(f"artifact", f"live-{n}") for n in range(5000)] + [stale]
        referenced = [(f"artifact", f"live-{n}") for n in range(5000)]
        self.assertEqual(unreferenced(instances, referenced), frozenset({stale}))
        # A large reference set likewise cannot hide a removable instance.
        self.assertEqual(unreferenced([stale], referenced), frozenset({stale}))

    def test_removal_only_without_referrer(self):
        instance = ("artifact", "digest-a")
        self.assertEqual(unreferenced([instance], []), frozenset({instance}))
        self.assertEqual(unreferenced([instance], [instance]), frozenset())

    def test_malformed_pairs_fail_closed(self):
        for bad in ([("artifact",)], [("Artifact", "digest")],
                    [("artifact", "line\nbreak")], ["artifact"], [42], [None]):
            with self.subTest(bad=bad):
                with self.assertRaises(Denied):
                    unreferenced(bad, [])
                with self.assertRaises(Denied):
                    unreferenced([], bad)


class ConfigWiring(Fixture):
    def test_command_mount_evidence_replacement_removal_and_cleanup_fence(self):
        from mizu.command_storage import command_storage
        from mizu.process import Result

        base = self.file.read_text()
        def configure(key):
            self.file.write_text(base + (f'''
[persistent.objects]
identity_value = "{key}"
mounts = [
  {{ mode = "rw", when = {{ role = "worker", kind = "experiment" }} }},
  {{ mode = "ro", when = {{ role = "reviewer", kind = "exec" }} }},
]
''' if key else ''))
            self.config = self.project.config = load(self.file)

        def invoke(role, op):
            ctx = self.context(role)
            result = ctx._op_exec_experiment(op, {"script": "true"})
            return fs.read_json(ctx.run_dir / 'commands' / (result['id'] + '.json'))

        configure('first')
        root = self.project.root / 'persistent/state-objects'
        old = root / digest(b'first')
        with patch('mizu.sandbox.assert_no_checkpoint'), patch('mizu.sandbox.remove_container', return_value=None) as cleanup, \
             patch('mizu.sandbox.run', return_value=Result(0, '', '', 'exited', 0)) as run:
            self.assertNotIn('persistent', invoke('worker', 'exec'))
            self.assertFalse(root.exists())
            with self.assertRaises(Denied):
                invoke('reviewer', 'exec')
            record = invoke('worker', 'experiment')
            self.assertEqual(record['persistent']['objects'],
                             {'mode': 'rw', 'identity': 'first', 'was_complete': False})
            self.assertIn('/persistent/objects', ' '.join(run.call_args.args[0]))
            self.assertTrue(invoke('reviewer', 'exec')['persistent']['objects']['was_complete'])
            self.assertRegex(' '.join(run.call_args.args[0]), '/persistent/objects(:ro|,readonly)')
            configure('second')
            cleanup.return_value = 'uncertain'
            with self.assertRaisesRegex(Denied, 'cleanup failed'):
                invoke('worker', 'experiment')
            self.assertFalse(old.exists())
            with self.assertRaisesRegex(Denied, 'recovery'):
                invoke('worker', 'experiment')
            configure(None)
            with self.assertRaisesRegex(Denied, 'recovery'), command_storage(self.project):
                pass
            new = root / digest(b'second')
            (new / 'owner').unlink()
            with command_storage(self.project):
                self.assertFalse(new.exists())

    def test_absent_persistent_table_is_empty(self):
        self.assertEqual(dict(self.config.persistent), {})

    def test_development_storage_is_opt_in_and_scoped_to_declared_kinds(self):
        from mizu.check_jobs import execution_key

        example = (ROOT / "examples/development/persistent.toml").read_text()
        self.file.write_text(self.file.read_text() + "\n" + example)
        configured = load(self.file)
        self.assertEqual(configured.staged_paths("verify"), ("target",))
        self.assertEqual(configured.staged_paths("experiment"), ("target",))
        self.assertFalse(configured.staged_paths("exec"))
        # A rule may scope one kind to a single declared path.
        scoped = parse_persistent({"artifacts": {
            "identity_from": ["execution"], "paths": ["target", "cache"],
            "mounts": [{"mode": "rw", "when": {"kind": "verify"}},
                       {"mode": "rw", "when": {"kind": "experiment", "path": "cache"}}]}})
        holder = dataclasses.replace(configured, persistent=scoped)
        self.assertEqual(holder.staged_paths("verify"), ("target", "cache"))
        self.assertEqual(holder.staged_paths("experiment"), ("cache",))
        with self.assertRaises(ConfigError):
            parse_persistent({"artifacts": {
                "identity_from": ["execution"], "paths": ["target"],
                "mounts": [{"mode": "rw", "when": {"kind": "verify", "path": "other"}}]}})
        raw = tomllib.loads(example)["persistent"]
        group = raw["artifacts"]
        group["mounts"] = [{"mode": "rw", "when": {"kind": "verify"}}]
        restricted = dataclasses.replace(configured, persistent=parse_persistent(raw))
        self.assertNotEqual(execution_key(restricted), execution_key(configured))
        self.assertEqual(restricted.staged_paths("experiment"), ())
        for bad in ({"paths": ["../other"]}, {"paths": ["same", "same"]},
                    {"identity_from": ["unknown"]}, {"mounts": [{"mode": "ro", "when": {}}]}):
            with self.subTest(bad=bad), self.assertRaises(ConfigError):
                parse_persistent({"artifacts": {**group, **bad}})
        with self.assertRaises(ConfigError):
            parse_persistent({"one": group, "two": group})

    def test_staged_path_count_bound_is_enforced_at_parse(self):
        from mizu.config import ConfigError
        from mizu.kernel import parse_persistent
        def declaration(count):
            return {"artifacts": {
                "paths": [f"tree{index}" for index in range(count)],
                "identity_from": ["execution"],
                "mounts": [{"mode": "rw", "when": {"kind": "verify"}}]}}
        self.assertEqual(len(parse_persistent(declaration(32))["artifacts"].paths), 32)
        with self.assertRaisesRegex(ConfigError, "at most 32 paths"):
            parse_persistent(declaration(33))

    def test_configuration_rejects_unavailable_identity_facts(self):
        self.file.write_text(self.file.read_text() + '''
[persistent.artifact]
identity_from = ["tier"]
mounts = []
''')
        with self.assertRaisesRegex(ConfigError, "unsupported command facts"):
            load(self.file)


if __name__ == "__main__":
    raise SystemExit(unittest.main())
