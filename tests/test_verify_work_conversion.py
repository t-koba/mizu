"""Stage-3 pre-cutover gate: the declared queue must reproduce the store.

The integration test uses the real Fixture, public CLI, work-item store and
converted chains; the gate only reads them. Pure tests inject malformed
inventory, page bounds and changed queue bodies without the CLI.
"""
import contextlib
import hashlib
import importlib.util
import io
import json
import os
import subprocess
import sys
import tomllib
import unittest
from pathlib import Path
from unittest.mock import call, patch

import support  # noqa: F401  (puts src on the path)
from support import Fixture, bind_delivery, write_fixture_json
from mizu.fs import canonical

ROOT = Path(__file__).resolve().parents[1]
GATE_SCRIPT = ROOT / "examples" / "development" / "verify_work_conversion.py"
CONVERT_SCRIPT = GATE_SCRIPT.with_name("convert_work.py")
VIEW_SCRIPT = GATE_SCRIPT.with_name("work_view.py")
SCHEMA = tomllib.loads(
    (ROOT / "examples" / "development" / "queues.toml").read_text(encoding="utf-8")
)["queues"]["work"]["schema"]
ITEM_A = "wi_" + "a" * 32
ITEM_B = "wi_" + "b" * 32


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


class CutoverGate(Fixture):
    def setUp(self):
        super().setUp()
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

    def make_retired_item(self):
        item = self.make_item("gate-retired", "Retired", "Retired description",
                              origin="retired-origin")
        directory = self.project.root / "work-items" / item
        seed = json.loads((directory / "create.json").read_text())["work_item"]
        last = {**seed, "rev": 2, "actor": "worker", "reason": None, "wait": None,
                "snapshot_id": None, "verification": None,
                "updated_at": seed["created_at"],
                "transition": {"from": "open", "to": "open"}}
        write_fixture_json(directory / "2.json", last)
        chain_digest = hashlib.sha256()
        for record in (seed, last):
            chain_digest.update(canonical(record) + b"\n")
        request = {"id": item, "expected_rev": 2, "status": "dropped", "actor": "worker",
                   "reason": "Exhausted and retired"}
        retirement = {"schema": 1, "request": request,
                      "request_sha256": hashlib.sha256(canonical(request)).hexdigest(),
                      "chain_sha256": chain_digest.hexdigest(),
                      "created_at": "2030-01-01T00:00:00+00:00"}
        write_fixture_json(directory / "retirement.json", retirement)
        return item

    def test_converted_chains_reproduce_the_store_view_before_cutover(self):
        opened = self.make_item("gate-open", "Open", "Open description",
                                scope="Open scope", origin="open-origin")
        doing = self.make_item("gate-doing", "Doing", "Doing description")
        self.store.transition(doing, expected_rev=1, status="doing", actor="searcher")
        doing_path = self.project.root / "work-items" / doing / "2.json"
        doing_record = json.loads(doing_path.read_text())
        doing_record["checks"] = ["gate-check"]
        doing_path.write_bytes(canonical(doing_record))
        wait = {"kind": "deadline", "at": "2035-01-01T00:00:00+00:00"}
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
        retired = self.make_retired_item()
        items = (opened, doing, blocked, done, dropped, retired)
        before_files = self.fingerprint()
        before_records = self.store.current_items()

        for item in items:
            result = self.convert_chain(item)
            self.assertEqual(result.returncode, 0, result.stderr)
        before_queue = self.queue_rows()
        gate = self.run_script(GATE_SCRIPT, "--project-root", str(self.project.root))
        self.assertEqual(gate.returncode, 0, gate.stderr)
        self.assertEqual(json.loads(gate.stdout),
                         {"project": "sample", "checked": len(items), "matched": True})
        self.assertEqual(self.queue_rows(), before_queue)
        self.assertEqual(self.fingerprint(), before_files)
        self.assertEqual(self.store.current_items(), before_records)


    def test_paged_inventory_conversion_and_gate_cover_101_closed_items(self):
        root = self.project.root
        expected = {}
        for i in range(103):
            title = f"Item {i}"
            item = self.make_item(f"paged-{i}", title, "Body", origin="paged")
            state = {"item": item, "title": title, "body": "Body", "kind": "item",
                     "status": "open", "rev": 1, "origin": '"paged"\n'}
            if i < 101:
                self.store.transition(item, expected_rev=1, status="dropped", actor="worker",
                                      reason="Closed")
                state.update(kind="completion", status="dropped", rev=2, reason="Closed",
                             **proof_fields({"delivery_schema": 1}))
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
        gate = self.run_script(GATE_SCRIPT, "--project-root", str(root))
        self.assertEqual(gate.returncode, 1, gate.stdout)
        self.assertIn("missing a converted chain message", gate.stderr)

        convert(missing)
        gate = self.run_script(GATE_SCRIPT, "--project-root", str(root))
        self.assertEqual(gate.returncode, 0, gate.stderr)
        self.assertEqual(json.loads(gate.stdout), {"project": "sample", "checked": 103,
                                                   "matched": True})
        view = self.run_script(VIEW_SCRIPT, "sample")
        self.assertEqual(view.returncode, 0, view.stderr)
        self.assertEqual(json.loads(view.stdout),
                         {"project": "sample", "items": [expected[item] for item in sorted(expected)]})
        self.assertEqual(self.fingerprint(), before)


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
        completion = row("completion", ITEM_A, 1, 2, body="Body", status="done",
                         **proof_fields({"statement": "Stored"}))
        store_view = GATE.project([seed, completion], SCHEMA)
        changed = (
            row("completion", ITEM_A, 1, 2, body="Body", status="done"),
            row("completion", ITEM_A, 1, 2, body="Body", status="done",
                **proof_fields({"statement": "Changed"})),
        )
        for other in changed:
            with self.subTest(body=other["body"]):
                queue_view = GATE.project([seed, other], SCHEMA)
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
                     "id": CONVERTER.message_id(ITEM_A, 1, "open")}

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
        completion = row("completion", ITEM_A, 1, 2, body="Body", status="done",
                         **proof_fields({"statement": "Stored"}))
        store_view = GATE.project([seed, completion], SCHEMA)
        queue_view = GATE.project([seed, completion], SCHEMA)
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
                            patch.object(CONVERTER, "cli", side_effect=[json.dumps(first), later_output]) as cli, \
                            patch.object(GATE, "chain_rows") as replay, contextlib.redirect_stderr(io.StringIO()) as err:
                        self.assertEqual(main(args), 1)
                        self.assertIn(diagnostic, err.getvalue())
                        self.assertEqual(cli.call_args_list, [start, resume])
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

    def test_gate_argument_bounds_fail_closed(self):
        root = ROOT / "sample"
        cases = (
            (["--pages", "1"], "argument error"),
            (["--project-root", str(root), "--pages", "0"], "--pages must be an integer"),
            (["--project-root", str(root), "--pages", "65"], "--pages must be an integer"),
            (["--project-root", str(ROOT / "Bad.Name")], "invalid project name"),
        )
        for args, expected in cases:
            with self.subTest(args=args), patch.object(CONVERTER, "cli") as cli_call, \
                    patch.object(GATE, "read_messages") as read:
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
