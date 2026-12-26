"""M1 step 3: read-only ref injection outside the working tree. Offline only."""
import dataclasses
import os
import unittest
from unittest.mock import patch

from support import Fixture
from mizu_development import vcs
from mizu.errors import Denied
from mizu.fs import digest

SHA_A = "a" * 40
SHA_B = "b" * 64


class VcsRefInjectionTests(Fixture):
    def test_inject_writes_readonly_files_outside_workspace(self):
        receipt = vcs.inject_refs(self.project.root, {"main": SHA_A, "feature/x": SHA_B})
        self.assertEqual(receipt, {"injected": 2, "prefix": "refs/remotes/upstream",
                                   "trust": "external-untrusted"})
        main = self.project.root / "upstream-refs/main"
        nested = self.project.root / "upstream-refs/feature/x"
        self.assertEqual(main.read_bytes(), (SHA_A + "\n").encode())
        self.assertEqual(nested.read_bytes(), (SHA_B + "\n").encode())
        for path in (main, nested):
            self.assertFalse(path.stat().st_mode & 0o222, f"{path} must not be writable")
        self.assertEqual(vcs.list_refs(self.project.root), ["feature/x", "main"])
        self.assertEqual(vcs.read_ref(self.project.root, "main"), SHA_A)
        # Harness state never appears in the product working tree.
        self.assertFalse((self.project.workspace / "refs").exists())
        self.assertFalse((self.project.workspace / "upstream-refs").exists())

    def test_store_outside_workspace_keeps_digest_stable(self):
        before = self.project.snapshots.capture_files(self.project.workspace)
        vcs.inject_refs(self.project.root, {"main": SHA_A})
        after = self.project.snapshots.capture_files(self.project.workspace)
        self.assertEqual(before["code_digest"], after["code_digest"])
        self.assertNotIn("refs/remotes/upstream/main", after["files"])
        self.assertNotIn("upstream-refs/main", after["files"])
        self.assertFalse((self.project.workspace / "refs").exists())

    def test_store_tampering_cannot_move_workspace_digest(self):
        vcs.inject_refs(self.project.root, {"main": SHA_A})
        before = self.project.snapshots.capture_files(self.project.workspace)
        target = self.project.root / "upstream-refs/main"
        target.chmod(0o600)
        target.write_bytes(("c" * 40 + "\n").encode())
        after = self.project.snapshots.capture_files(self.project.workspace)
        self.assertEqual(before["code_digest"], after["code_digest"])

    def test_conflicting_ref_tree_leaves_prior_view_intact(self):
        root = self.project.root
        vcs.inject_refs(root, {"main": SHA_A})
        with self.assertRaises(Denied):
            vcs.inject_refs(root, {"topic/sub/head": SHA_B, "topic": SHA_A})
        self.assertEqual(vcs.list_refs(root), ["main"])
        self.assertEqual(vcs.read_ref(root, "main"), SHA_A)

    def test_refresh_preserves_unchanged_refs_and_replaces_only_differences(self):
        root = self.project.root
        vcs.inject_refs(root, {"main": SHA_A, "old": SHA_B, "topic": SHA_A})
        main = root / "upstream-refs/main"
        before = main.stat()
        vcs.inject_refs(root, {"main": SHA_A, "topic": "c" * 40})
        self.assertEqual(vcs.list_refs(root), ["main", "topic"])
        self.assertEqual(vcs.read_ref(root, "topic"), "c" * 40)
        self.assertTrue(os.path.samestat(before, main.stat()))
        main.chmod(0o600)
        vcs.inject_refs(root, {"main": SHA_A})
        self.assertFalse(main.stat().st_mode & 0o222)

    def test_flat_ref_replaced_by_nested_ref(self):
        vcs.inject_refs(self.project.root, {"topic": SHA_A})
        desired = {"topic/sub": SHA_B}
        vcs.inject_refs(self.project.root, desired)
        self.assertEqual(vcs.list_refs(self.project.root), sorted(desired))
        self.assertEqual(vcs.read_ref(self.project.root, "topic/sub"), SHA_B)

    def test_nested_ref_replaced_by_flat_ref(self):
        vcs.inject_refs(self.project.root, {"topic/sub": SHA_A})
        desired = {"topic": SHA_B}
        vcs.inject_refs(self.project.root, desired)
        self.assertEqual(vcs.list_refs(self.project.root), sorted(desired))
        self.assertEqual(vcs.read_ref(self.project.root, "topic"), SHA_B)

    def test_nested_refs_pruned_to_empty_then_flat(self):
        vcs.inject_refs(self.project.root, {"topic/sub/leaf": SHA_A})
        vcs.inject_refs(self.project.root, {})
        base = self.project.root / "upstream-refs"
        self.assertTrue(base.is_dir())
        self.assertEqual(list(base.iterdir()), [])
        self.assertEqual(vcs.list_refs(self.project.root), [])
        desired = {"topic": SHA_B}
        vcs.inject_refs(self.project.root, desired)
        self.assertEqual(vcs.list_refs(self.project.root), sorted(desired))
        self.assertEqual(vcs.read_ref(self.project.root, "topic"), SHA_B)

    def test_invalid_ref_names_refused(self):
        bad_names = ["", "../escape", "/absolute", "a//b", ".", "..", "a/./b",
                     "with\nnewline", "with:colon", "back\\slash", "x" * 513,
                     "main\x1b[2K\r", "main\u202e", "main\x7f", "main\x85",
                     "main\u200b", "main\r", "main\u2066"]
        for name in bad_names:
            with self.assertRaises(Denied, msg=repr(name)):
                vcs.inject_refs(self.project.root, {name: SHA_A})
        for refs in ({"main": "xyz"}, {"main": "A" * 40}, {"main": "a" * 39},
                     {"ok": SHA_A, "../escape": SHA_B}, "not-a-dict",
                     {f"r{i}": SHA_A for i in range(4097)}):
            with self.assertRaises(Denied, msg=repr(refs)[:60]):
                vcs.validate_refs(refs)
        # Adapter-side shape validation shares the same gate.
        with self.assertRaises(Denied):
            vcs.validate_refs({"../escape": SHA_A})

    def test_unreadable_ref_subtree_is_not_an_empty_branch_inventory(self):
        root = self.project.root
        vcs.inject_refs(root, {"topic/head": SHA_A})
        scan = os.scandir

        def fail_topic(path):
            if os.fspath(path) == os.fspath(root / "upstream-refs/topic"):
                raise PermissionError("unreadable ref subtree")
            return scan(path)

        with patch("os.scandir", side_effect=fail_topic):
            with self.assertRaises((Denied, OSError)):
                vcs.list_refs(root)
            with self.assertRaises(Denied):
                vcs.inject_refs(root, {})

    def test_symlink_escape_refused(self):
        (self.project.root / "upstream-refs").symlink_to("/tmp")
        with self.assertRaises(Denied):
            vcs.inject_refs(self.project.root, {"main": SHA_A})
        with self.assertRaises(Denied):
            vcs.list_refs(self.project.root)
        # Workspace paths remain untouched; host refs stay in their own store.
        (self.project.root / "upstream-refs").unlink()
        (self.project.workspace / "refs").mkdir(exist_ok=True)
        (self.project.workspace / "refs" / "remotes").symlink_to("/tmp")
        receipt = vcs.inject_refs(self.project.root, {"main": SHA_A})
        self.assertEqual(receipt["injected"], 1)
        self.assertTrue((self.project.workspace / "refs" / "remotes").is_symlink())
        with self.assertRaisesRegex(Denied, "collides with the reserved virtual"):
            self.context("worker").handle("read", {"path": "refs/remotes/upstream/main"})

    def test_symlink_target_refused(self):
        vcs.inject_refs(self.project.root, {"main": SHA_A})
        target = self.project.root / "upstream-refs/main"
        target.chmod(0o600)
        target.unlink()
        target.symlink_to("/etc/hostname")
        with self.assertRaises(Denied):
            vcs.inject_refs(self.project.root, {"main": SHA_A})
        with self.assertRaises(Denied):
            vcs.read_ref(self.project.root, "main")

    def test_reserved_prefix_reported_without_moving_digest(self):
        reserved_dir = self.project.workspace / "refs/remotes/upstream"
        reserved_dir.mkdir(parents=True)
        (reserved_dir / "main").write_bytes((SHA_A + "\n").encode())
        genuine = self.project.workspace / "refs/remotes/upstream/notes.txt"
        genuine.write_text("genuine notes\n")
        captured = self.project.snapshots.capture_files(self.project.workspace)
        self.assertNotIn("refs/remotes/upstream/main", captured["files"])
        self.assertNotIn("refs/remotes/upstream/notes.txt", captured["files"])
        self.assertEqual(sorted(captured["reserved"]),
                         ["refs/remotes/upstream/main", "refs/remotes/upstream/notes.txt"])
        self.assertEqual(captured["skipped"], [])
        # The reservation never moves the digest: same tree minus the
        # reserved subtree captures identically.
        (reserved_dir / "main").unlink()
        genuine.unlink()
        plain = self.project.snapshots.capture_files(self.project.workspace)
        self.assertEqual(plain["reserved"], [])
        self.assertEqual(captured["code_digest"], plain["code_digest"])

    def test_plain_import_refuses_reserved_prefix(self):
        from mizu.project import initialize
        source = self.root / "reservedsource"
        (source / "refs/remotes/upstream").mkdir(parents=True)
        (source / "refs/remotes/upstream/main").write_bytes((SHA_A + "\n").encode())
        (source / "app.py").write_bytes(b"VALUE = 2\n")
        with self.assertRaisesRegex(Denied, "reserved virtual prefix"):
            initialize(self.config, "reserved", source, self.goal,
                       ["worker"], ["python3 -m unittest"])

    def test_without_vcs_the_workspace_owns_the_path(self):
        from mizu.config import load
        from mizu.project import Project
        before, rest = self.file.read_text().split("[vcs]", 1)
        self.file.write_text(before + "[web]" + rest.split("[web]", 1)[1])
        self.config = load(self.file)
        self.project = Project(self.config, "sample")
        vcs.inject_refs(self.project.root, {"stale": SHA_A})
        name = "refs/remotes/upstream/main"
        path = self.project.workspace / name
        path.parent.mkdir(parents=True)
        path.write_bytes(b"project data")
        self.assertIn(name, self.project.snapshots.capture_files(self.project.workspace)["files"])
        worker = self.context()
        files = worker.handle("files", {})["files"]
        self.assertIn(name, files)
        self.assertNotIn("refs/remotes/upstream/stale", files)
        self.assertEqual(worker.handle("read", {"path": name})["text"], "project data")

    def test_read_refuses_and_preserves_workspace_collision(self):
        collision = self.project.workspace / "refs/remotes/upstream/main"
        collision.parent.mkdir(parents=True)
        original = b"genuine file, not a ref\n"
        collision.write_bytes(original)
        vcs.inject_refs(self.project.root, {"main": SHA_A})
        self.assertEqual(collision.read_bytes(), original)
        worker = self.context("worker")
        with self.assertRaisesRegex(Denied, "collides with the reserved virtual"):
            worker.handle("read", {"path": "refs/remotes/upstream/main"})
        collision.unlink()
        result = worker.handle("read", {"path": "refs/remotes/upstream/main"})
        self.assertEqual(result["text"], SHA_A)

    def test_read_refuses_workspace_collision_for_nonregular_entries(self):
        from mizu_development import vcs as _vcs
        _vcs.inject_refs(self.project.root, {"main": SHA_A})
        worker = self.context("worker")
        collision = self.project.workspace / "refs/remotes/upstream/main"
        collision.parent.mkdir(parents=True)
        (self.project.workspace / "app.py").write_bytes(b"VALUE = 2\n")
        collision.symlink_to(self.project.workspace / "app.py")
        with self.assertRaisesRegex(Denied, "collides with the reserved virtual"):
            worker.handle("read", {"path": "refs/remotes/upstream/main"})
        collision.unlink()
        collision.mkdir()
        with self.assertRaisesRegex(Denied, "collides with the reserved virtual"):
            worker.handle("read", {"path": "refs/remotes/upstream/main"})
        collision.rmdir()
        result = worker.handle("read", {"path": "refs/remotes/upstream/main"})
        self.assertEqual(result["text"], SHA_A)

    def test_virtual_namespace_has_an_exact_component_boundary(self):
        worker = self.context("worker")
        prefix = "refs/remotes/upstream"
        neighbor = self.project.workspace / (prefix + "-notes")
        neighbor.parent.mkdir(parents=True, exist_ok=True)
        neighbor.write_bytes(b"notes")
        self.assertEqual(worker.handle("read", {"path": prefix + "-notes"})["text"], "notes")
        for suffix in ("", "/../x", "/", "/a:bad"):
            with self.assertRaises(Denied):
                worker.handle("read", {"path": prefix + suffix})

    def test_files_and_read_views_show_refs_readonly(self):
        vcs.inject_refs(self.project.root, {"main": SHA_A})
        worker = self.context("worker")
        self.assertIn("refs/remotes/upstream/main", worker.handle("files", {})["files"])
        result = worker.handle("read", {"path": "refs/remotes/upstream/main"})
        self.assertEqual(result["path"], "refs/remotes/upstream/main")
        self.assertEqual(result["text"], SHA_A)
        self.assertEqual(result["content_id"], digest(SHA_A.encode()))
        self.assertIsNone(result["next_offset"])
        # Read roles see refs from the harness store even though their
        # materialized snapshot input excludes them.
        reviewer = self.context("reviewer")
        self.assertIn("refs/remotes/upstream/main", reviewer.handle("files", {})["files"])
        self.assertEqual(reviewer.handle("read", {"path": "refs/remotes/upstream/main"})["text"], SHA_A)
        # Unknown refs stay refused, not empty reads.
        with self.assertRaises(Denied):
            worker.handle("read", {"path": "refs/remotes/upstream/missing"})

    def test_none_workspace_sees_no_refs(self):
        vcs.inject_refs(self.project.root, {"main": SHA_A})
        ctx = self.context("reviewer")
        ctx.role = dataclasses.replace(ctx.role, workspace="none",
                                       capabilities=("files", "read", "finish"))
        self.assertEqual(ctx.handle("files", {})["files"], [])
        with self.assertRaises(Denied):
            ctx.handle("read", {"path": "refs/remotes/upstream/main"})


if __name__ == "__main__":
    raise SystemExit(unittest.main())
