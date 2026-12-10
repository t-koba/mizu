"""Userland terminal receipts: exact identity and digest, fail-closed matching."""
import contextlib
import dataclasses
import hashlib
import io
import json
import os
import sys
import tempfile
import tomllib
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import support  # noqa: F401  (puts src on the path)
from support import DevelopmentWorkFixture, bind_delivery, retired_store
from mizu import work_item_events
from mizu.project import Project

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = tomllib.loads(
    (ROOT / "examples" / "development" / "queues.toml").read_text(encoding="utf-8")
)["queues"]["work"]["schema"]
sys.path.insert(0, str(ROOT / "examples" / "development"))
import convert_work
import work_receipts
import work_view

ITEM = "wi_" + "a" * 32
ACK = "2026-12-10T00:00:00+00:00"


def payload(status="done", rev=4, title="Terminal"):
    return {"kind": "transition", "item": ITEM, "rev": rev, "status": status,
            "title": title}


def terminal(body=None, creator="worker"):
    return {"payload": body or payload(), "creator": creator}


def roles():
    return {"worker": {"actions": ["done"], "sources": "own"},
            "reviewer": {"actions": ["done"], "sources": "any"},
            "reporter": {"actions": ["dropped"], "sources": "any"}}


class ReceiptSummaryTests(unittest.TestCase):
    def test_missing_receipt_is_pending_never_acknowledged(self):
        result = work_receipts.report([terminal()], [], roles())
        self.assertEqual(result["coverage"], "replayed_terminal_events_only")
        self.assertTrue(result["supported"])
        event = f"work_item:{ITEM}:4"
        self.assertEqual(result["roles"]["worker"]["pending"], [event])
        self.assertEqual(result["roles"]["worker"]["acknowledged"], [])
        self.assertEqual(result["roles"]["reviewer"]["pending"], [event])
        self.assertEqual(result["roles"]["reporter"],
                         {"pending": [], "pending_count": 0,
                          "acknowledged": [], "acknowledged_count": 0})

    def test_exact_receipt_acknowledges_only_its_role(self):
        body = payload()
        receipt = work_receipts.build_receipt("worker", body, ACK)
        self.assertEqual(receipt["source"], "work_item")
        self.assertEqual(receipt["event"], f"work_item:{ITEM}:4")
        self.assertEqual(receipt["digest"], hashlib.sha256(
            json.dumps(body, ensure_ascii=False, sort_keys=True,
                       separators=(",", ":")).encode("utf-8")).hexdigest())
        result = work_receipts.report([terminal(body)], [receipt], roles())
        self.assertTrue(result["supported"])
        event = f"work_item:{ITEM}:4"
        self.assertEqual(result["roles"]["worker"]["acknowledged"], [event])
        self.assertEqual(result["roles"]["worker"]["acknowledged_count"], 1)
        self.assertEqual(result["roles"]["reviewer"]["pending"], [event])

    def test_wrong_digest_refuses_the_report(self):
        body = payload()
        receipt = work_receipts.build_receipt("worker", body, ACK)
        changed = receipt | {"digest": "0" * 64}
        result = work_receipts.report([terminal(body)], [changed], roles())
        self.assertFalse(result["supported"])
        self.assertEqual(result["coverage"], "incomplete")
        self.assertNotIn("roles", result)

    def test_duplicate_receipts_refuse_the_report(self):
        body = payload()
        receipt = work_receipts.build_receipt("worker", body, ACK)
        result = work_receipts.report([terminal(body)], [receipt, receipt], roles())
        self.assertFalse(result["supported"])
        self.assertIn("duplicate", result["error"])

    def test_unestablished_event_refuses_the_report(self):
        receipt = work_receipts.build_receipt("worker", payload(), ACK)
        other = payload(rev=5)
        result = work_receipts.report([terminal(other)], [receipt], roles())
        self.assertFalse(result["supported"])
        self.assertIn("cannot be established", result["error"])

    def test_duplicate_terminal_event_refuses_the_report(self):
        result = work_receipts.report(
            [terminal(payload()), terminal(payload(title="Changed"))], [], roles())
        self.assertFalse(result["supported"])
        self.assertIn("duplicate terminal", result["error"])

    def test_malformed_receipts_refuse_the_report(self):
        body = payload()
        good = work_receipts.build_receipt("worker", body, ACK)
        cases = {
            "extra": good | {"extra": 1},
            "missing": {key: value for key, value in good.items() if key != "digest"},
            "source": good | {"source": "queue"},
            "role": good | {"role": "Worker"},
            "event": good | {"event": f"work_item:{ITEM}"},
            "digest": good | {"digest": "A" * 64},
            "naive": good | {"acknowledged_at": "2026-12-10T00:00:00"},
            "timestamp": good | {"acknowledged_at": "not-a-time"},
        }
        for name, receipt in cases.items():
            with self.subTest(name=name):
                result = work_receipts.report([terminal(body)], [receipt], roles())
                self.assertFalse(result["supported"])
                self.assertEqual(result["coverage"], "incomplete")
                self.assertNotIn("roles", result)

    def test_current_route_drops_stale_receipts_after_validating_digest(self):
        body = payload()
        cases = (
            ("action", roles(), "reporter"),
            ("source", {"reviewer": {"actions": ["done"], "sources": "own"}},
             "reviewer"),
        )
        for route, subscriptions, role in cases:
            with self.subTest(route=route):
                receipt = work_receipts.build_receipt(role, body, ACK)
                reported = work_receipts.report([terminal(body)], [receipt], subscriptions)
                self.assertTrue(reported["supported"])
                self.assertEqual(reported["roles"][role]["pending"], [])
                self.assertEqual(reported["roles"][role]["acknowledged"], [])
                planned = work_receipts.plan([terminal(body)], [receipt], subscriptions, ACK)
                self.assertTrue(planned["supported"])
                self.assertFalse(any(row["role"] == role for row in planned["receipts"]))

                corrupt = receipt | {"digest": "0" * 64}
                for result in (
                    work_receipts.report([terminal(body)], [corrupt], subscriptions),
                    work_receipts.plan([terminal(body)], [corrupt], subscriptions, ACK),
                ):
                    self.assertFalse(result["supported"])
                    self.assertEqual(result["coverage"], "incomplete")
                    self.assertNotIn("roles", result)

    def test_imported_item_without_creator_has_no_own_route(self):
        result = work_receipts.report([terminal(creator=None)], [], roles())
        self.assertTrue(result["supported"])
        self.assertEqual(result["roles"]["worker"]["pending"], [])
        self.assertEqual(result["roles"]["reviewer"]["pending"],
                         [f"work_item:{ITEM}:4"])

    def test_non_terminal_kinds_refuse_the_report(self):
        for body in (
            {key: value for key, value in payload().items() if key != "kind"},
            payload() | {"kind": "item"},
            payload() | {"kind": "wait"},
        ):
            with self.subTest(kind=body.get("kind")):
                with self.assertRaises(work_receipts.ReceiptError):
                    work_receipts.identity(body)
                result = work_receipts.report([terminal(body)], [], roles())
                self.assertFalse(result["supported"])
                self.assertEqual(result["coverage"], "incomplete")

    def test_completion_kind_is_a_terminal_event(self):
        body = payload() | {"kind": "completion"}
        self.assertEqual(work_receipts.identity(body), f"work_item:{ITEM}:4")

    def test_unhashable_subscription_actions_refuse_without_raising(self):
        for actions in ([["done"]], [{"done": True}], [None],
                        ["done", ["dropped"]]):
            with self.subTest(actions=actions):
                result = work_receipts.report(
                    [terminal()], [],
                    {"worker": {"actions": actions, "sources": "own"}})
                self.assertFalse(result["supported"])
                self.assertEqual(result["coverage"], "incomplete")
                self.assertIn("error", result)
        accepted = work_receipts.report(
            [terminal()], [],
            {"worker": {"actions": ("done",), "sources": "own"}})
        self.assertTrue(accepted["supported"])

    def test_plan_emits_only_missing_receipts_for_current_lanes(self):
        body = payload()
        result = work_receipts.plan([terminal(body)], [], roles(), ACK)
        self.assertTrue(result["supported"])
        self.assertEqual(result["coverage"], "missing_receipts_for_current_lanes")
        self.assertFalse(result["source_coverage_proved"])
        self.assertEqual([receipt["role"] for receipt in result["receipts"]],
                         ["reviewer", "worker"])
        follow = work_receipts.report([terminal(body)], result["receipts"], roles())
        self.assertTrue(follow["supported"])
        self.assertEqual(follow["roles"]["worker"]["acknowledged_count"], 1)
        self.assertEqual(follow["roles"]["reviewer"]["acknowledged_count"], 1)
        self.assertEqual(follow["roles"]["reporter"]["pending_count"], 0)

    def test_plan_skips_existing_and_non_route_lanes(self):
        body = payload()
        existing = work_receipts.build_receipt("worker", body, ACK)
        stale = work_receipts.build_receipt("reporter", body, ACK)
        result = work_receipts.plan([terminal(body)], [existing, stale], roles(), ACK)
        self.assertTrue(result["supported"])
        self.assertEqual([receipt["role"] for receipt in result["receipts"]],
                         ["reviewer"])
        follow = work_receipts.report(
            [terminal(body)], [existing, stale] + result["receipts"], roles())
        self.assertTrue(follow["supported"])
        self.assertEqual(follow["roles"]["worker"]["acknowledged_count"], 1)
        self.assertEqual(follow["roles"]["reviewer"]["acknowledged_count"], 1)
        self.assertEqual(follow["roles"]["reporter"]["acknowledged_count"], 0)

    def test_plan_refuses_wrong_digest_and_bad_ack_time(self):
        body = payload()
        existing = work_receipts.build_receipt("worker", body, ACK)
        wrong = existing | {"digest": "0" * 64}
        result = work_receipts.plan([terminal(body)], [wrong], roles(), ACK)
        self.assertFalse(result["supported"])
        self.assertEqual(result["coverage"], "incomplete")
        self.assertIn("digest", result["error"])
        naive = work_receipts.plan([terminal(body)], [], roles(),
                                   "2026-12-10T00:00:00")
        self.assertFalse(naive["supported"])
        self.assertIn("timezone", naive["error"])

    def test_invalid_payload_and_subscription_refuse(self):
        with self.assertRaises(work_receipts.ReceiptError):
            work_receipts.build_receipt("worker", payload(status="doing"), ACK)
        with self.assertRaises(work_receipts.ReceiptError):
            work_receipts.build_receipt("worker", payload(), "2026-12-10T00:00:00")
        cases = (
            {"worker": {"actions": ["done"], "sources": "some"}},
            {"worker": {"actions": ["doing"], "sources": "own"}},
            {"worker": {"actions": ["done", "done"], "sources": "own"}},
            {"Worker": {"actions": ["done"], "sources": "own"}},
        )
        for subscriptions in cases:
            with self.subTest(subscriptions=subscriptions):
                result = work_receipts.report([terminal()], [], subscriptions)
                self.assertFalse(result["supported"])
        empty = work_receipts.report(
            [terminal()], [], {"worker": {"actions": [], "sources": "own"}})
        self.assertTrue(empty["supported"])
        self.assertEqual(empty["roles"]["worker"],
                         {"pending": [], "pending_count": 0,
                          "acknowledged": [], "acknowledged_count": 0})


class ReceiptCliTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="mizu-receipts-")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.terminal = self.root / "terminals.jsonl"
        self.receipts = self.root / "receipts.jsonl"
        self.roles = self.root / "roles.json"
        self.terminal.write_text(json.dumps(terminal()) + "\n", encoding="utf-8")
        self.roles.write_text(json.dumps(roles()), encoding="utf-8")

    def run_main(self):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            code = work_receipts.main([
                "--terminals", str(self.terminal),
                "--receipts", str(self.receipts),
                "--roles", str(self.roles)])
        return code, json.loads(output.getvalue())

    def test_cli_reports_pending_and_acknowledged(self):
        receipt = work_receipts.build_receipt("worker", payload(), ACK)
        self.receipts.write_text(json.dumps(receipt) + "\n", encoding="utf-8")
        code, result = self.run_main()
        self.assertEqual(code, 0)
        self.assertTrue(result["supported"])
        self.assertEqual(result["coverage"], "replayed_terminal_events_only")
        self.assertEqual(result["roles"]["worker"]["acknowledged_count"], 1)
        self.assertEqual(result["roles"]["reviewer"]["pending_count"], 1)

    def test_cli_exits_nonzero_when_unsupported(self):
        receipt = work_receipts.build_receipt("worker", payload(), ACK)
        receipt["digest"] = "0" * 64
        self.receipts.write_text(json.dumps(receipt) + "\n", encoding="utf-8")
        code, result = self.run_main()
        self.assertEqual(code, 1)
        self.assertFalse(result["supported"])
        self.assertNotIn("roles", result)

    def test_cli_refuses_oversized_or_malformed_inputs(self):
        self.receipts.write_text("{}\n", encoding="utf-8")
        with patch.object(work_receipts, "MAX_INPUT_BYTES", 10):
            code, result = self.run_main()
        self.assertEqual(code, 1)
        self.assertFalse(result["supported"])
        self.assertIn("byte bound", result["error"])

        output = io.StringIO()
        with patch.object(work_receipts, "MAX_INPUT_BYTES", 10), \
                contextlib.redirect_stdout(output):
            plan_code = work_receipts.main([
                "--terminals", str(self.terminal),
                "--receipts", str(self.receipts),
                "--roles", str(self.roles), "--plan", "--acknowledged-at", ACK])
        plan_result = json.loads(output.getvalue())
        self.assertEqual(plan_code, 1)
        self.assertFalse(plan_result["supported"])
        self.assertIn("byte bound", plan_result["error"])

        self.terminal.write_text("not json\n", encoding="utf-8")
        code, result = self.run_main()
        self.assertEqual(code, 1)
        self.assertFalse(result["supported"])
        self.assertIn("JSON lines", result["error"])

    def test_input_read_is_bounded_when_file_grows_after_stat(self):
        class _RecordingReader(io.BytesIO):
            def __init__(self, contents):
                super().__init__(contents)
                self.read_sizes = []
                self.bytes_read = 0

            def read(self, size=-1):
                self.read_sizes.append(size)
                result = super().read(size)
                self.bytes_read += len(result)
                return result

        reader = _RecordingReader(b"x" * 100)
        with (patch.object(work_receipts, "MAX_INPUT_BYTES", 10),
              patch.object(work_receipts.Path, "stat",
                           return_value=SimpleNamespace(st_size=1)),
              patch.object(work_receipts.Path, "open", return_value=reader)):
            with self.assertRaises(work_receipts.ReceiptError):
                work_receipts._input_text(self.receipts, "receipts")
        self.assertEqual(reader.read_sizes, [11])
        self.assertEqual(reader.bytes_read, 11)

    def test_cli_jsonl_literal_line_separator_matches_escaped_form(self):
        body = payload(title="Terminal\u2028label")
        receipt = work_receipts.build_receipt("worker", body, ACK)
        self.receipts.write_text(json.dumps(receipt) + "\n", encoding="utf-8")
        results = []
        for ensure_ascii in (False, True):
            with self.subTest(ensure_ascii=ensure_ascii):
                text = json.dumps(terminal(body), ensure_ascii=ensure_ascii) + "\r\n"
                self.terminal.write_bytes(text.encode("utf-8"))
                results.append(self.run_main())
        self.assertEqual(results[0], results[1])
        self.assertEqual(results[0][0], 0)
        self.assertTrue(results[0][1]["supported"])

    def test_cli_reports_surrogate_payloads_as_unsupported_without_traceback(self):
        body = payload(title="Terminal\ud800")
        self.terminal.write_text(
            json.dumps(terminal(body), ensure_ascii=True) + "\n", encoding="utf-8")
        receipt = work_receipts.build_receipt("worker", payload(), ACK)
        self.receipts.write_text(json.dumps(receipt) + "\n", encoding="utf-8")
        cases = (("report", []), ("plan", ["--plan", "--acknowledged-at", ACK]))
        for mode, extra in cases:
            with self.subTest(mode=mode):
                output = io.StringIO()
                errors = io.StringIO()
                with contextlib.redirect_stdout(output), contextlib.redirect_stderr(errors):
                    code = work_receipts.main([
                        "--terminals", str(self.terminal),
                        "--receipts", str(self.receipts),
                        "--roles", str(self.roles), *extra])
                result = json.loads(output.getvalue())
                self.assertEqual(code, 1)
                self.assertFalse(result["supported"])
                self.assertEqual(result["coverage"], "incomplete")
                self.assertEqual(errors.getvalue(), "")

    def test_cli_plan_outputs_missing_receipts(self):
        self.receipts.write_text("", encoding="utf-8")
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            code = work_receipts.main([
                "--terminals", str(self.terminal),
                "--receipts", str(self.receipts),
                "--roles", str(self.roles),
                "--plan", "--acknowledged-at", ACK])
        self.assertEqual(code, 0)
        result = json.loads(output.getvalue())
        self.assertTrue(result["supported"])
        self.assertEqual(result["coverage"], "missing_receipts_for_current_lanes")
        self.assertEqual(len(result["receipts"]), 2)
        self.receipts.write_text(
            "\n".join(json.dumps(receipt) for receipt in result["receipts"]) + "\n",
            encoding="utf-8")
        code, report = self.run_main()
        self.assertEqual(code, 0)
        self.assertEqual(report["roles"]["worker"]["acknowledged_count"], 1)
        self.assertEqual(report["roles"]["reviewer"]["acknowledged_count"], 1)

    def test_cli_plan_requires_acknowledged_at(self):
        self.receipts.write_text("", encoding="utf-8")
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            code = work_receipts.main([
                "--terminals", str(self.terminal),
                "--receipts", str(self.receipts),
                "--roles", str(self.roles),
                "--plan"])
        self.assertEqual(code, 1)
        result = json.loads(output.getvalue())
        self.assertFalse(result["supported"])
        self.assertIn("requires --acknowledged-at", result["error"])

    def test_cli_refuses_missing_input_as_unsupported(self):
        code, result = self.run_main()
        self.assertEqual(code, 1)
        self.assertFalse(result["supported"])
        self.assertIn("unreadable", result["error"])


class ConvertedChainReceiptTests(DevelopmentWorkFixture):
    def setUp(self):
        super().setUp()
        configured = dict(self.config.roles)
        configured["worker"] = dataclasses.replace(
            configured["worker"], work_item_events=("done",), work_item_sources="own")
        configured["reviewer"] = dataclasses.replace(
            configured["reviewer"], work_item_events=("done",), work_item_sources="any")
        configured["reporter"] = dataclasses.replace(
            configured["reporter"], work_item_events=("dropped",), work_item_sources="any")
        self.config = dataclasses.replace(self.config, roles=configured)
        self.project = Project(self.config, self.project.name)
        self.store = self.project.work_items

    def snapshot(self):
        captured = self.project.snapshots.capture_files(self.project.workspace)
        verification = {"passed": True, "code_digest": captured["code_digest"], "run": "run-1"}
        snapshot = self.project.snapshots.create(
            captured, goal="Goal", state="State", run="run-1", outcome="done",
            summary="Snapshot", verification=verification)
        self.project.snapshots.publish(snapshot)
        return snapshot

    def test_cli_projects_terminal_rows_for_receipts(self):
        snapshot = self.snapshot()
        seed = self.store.create(actor="worker", idempotency_key="receipts-cli",
                                 title="Receipt CLI")["record"]["work_item"]
        bind_delivery(self.project, seed["id"], snapshot["id"])
        self.store.transition(seed["id"], expected_rev=3, status="done", actor="worker",
                              reason="Done", snapshot_id=snapshot["id"])
        _, messages = convert_work.chain_plan(self.project.root, seed["id"], SCHEMA)
        for message in messages:
            self.project.kernel_queues.append(
                "work", message["body"], "host", id=message["id"],
                refs=message.get("refs", []))
        output = io.StringIO()
        with patch.dict(os.environ, {"MIZU_CONFIG": str(self.file)}):
            with contextlib.redirect_stdout(output):
                code = work_view.main([self.project.name, "--terminal-rows"])
        self.assertEqual(code, 0)
        rows = [json.loads(line) for line in output.getvalue().splitlines()]
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["creator"], "worker")
        self.assertEqual(rows[0]["payload"]["status"], "done")
        receipt = work_receipts.build_receipt("worker", rows[0]["payload"], ACK)
        result = work_receipts.report(rows, [receipt], {
            "worker": {"actions": ["done"], "sources": "own"},
            "reviewer": {"actions": ["done"], "sources": "any"},
        })
        self.assertTrue(result["supported"])
        self.assertEqual(result["roles"]["worker"]["acknowledged_count"], 1)
        self.assertEqual(result["roles"]["reviewer"]["pending_count"], 1)

    def test_operator_terminal_rows_and_plan_survive_store_retirement(self):
        snapshot = self.snapshot()
        done = self.store.create(actor="worker", idempotency_key="receipts-cli-done",
                                 title="Operator done")["record"]["work_item"]
        bind_delivery(self.project, done["id"], snapshot["id"])
        self.store.transition(done["id"], expected_rev=3, status="done", actor="worker",
                              reason="Done", snapshot_id=snapshot["id"])
        dropped = self.store.create(actor="worker", idempotency_key="receipts-cli-dropped",
                                    title="Operator dropped")["record"]["work_item"]
        self.store.transition(dropped["id"], expected_rev=1, status="dropped",
                              actor="worker", reason="Not needed")
        for item in (done["id"], dropped["id"]):
            for message in convert_work.chain_plan(self.project.root, item, SCHEMA)[1]:
                self.project.kernel_queues.append(
                    "work", message["body"], "host", id=message["id"],
                    refs=message.get("refs", []))

        def terminal_rows():
            output = io.StringIO()
            with patch.dict(os.environ, {"MIZU_CONFIG": str(self.file)}):
                with contextlib.redirect_stdout(output):
                    code = work_view.main([self.project.name, "--terminal-rows"])
            return code, output.getvalue()

        role_settings = {
            "worker": {"actions": ["done"], "sources": "own"},
            "reviewer": {"actions": ["done"], "sources": "any"},
            "reporter": {"actions": ["dropped"], "sources": "any"},
        }
        with tempfile.TemporaryDirectory(prefix="mizu-receipt-cli-") as directory:
            directory = Path(directory)
            terminals, receipts = directory / "terminals.jsonl", directory / "receipts.jsonl"
            roles_path = directory / "roles.json"
            roles_path.write_text(json.dumps(role_settings), encoding="utf-8")

            def plan(rows):
                terminals.write_text(rows, encoding="utf-8")
                receipts.write_text("", encoding="utf-8")
                output = io.StringIO()
                with contextlib.redirect_stdout(output):
                    code = work_receipts.main([
                        "--terminals", str(terminals), "--receipts", str(receipts),
                        "--roles", str(roles_path), "--plan",
                        "--acknowledged-at", ACK])
                return code, output.getvalue()

            before_code, before_rows = terminal_rows()
            before_plan_code, before_plan = plan(before_rows)
            with retired_store(self.project):
                after_code, after_rows = terminal_rows()
                after_plan_code, after_plan = plan(after_rows)

        self.assertEqual((before_code, after_code), (0, 0))
        self.assertEqual(after_rows, before_rows)
        self.assertEqual({row["payload"]["status"] for row in
                          (json.loads(line) for line in after_rows.splitlines())},
                         {"done", "dropped"})
        self.assertEqual((before_plan_code, after_plan_code), (0, 0))
        self.assertEqual(after_plan, before_plan)
        self.assertEqual(len(json.loads(after_plan)["receipts"]), 3)

    def test_inventory_only_projection_emits_no_terminal_row(self):
        snapshot = self.snapshot()
        seed = self.store.create(actor="worker", idempotency_key="receipts-inventory",
                                 title="Inventory only")["record"]["work_item"]
        bind_delivery(self.project, seed["id"], snapshot["id"])
        self.store.transition(seed["id"], expected_rev=3, status="done", actor="worker",
                              reason="Done", snapshot_id=snapshot["id"])
        record = self.store.get(seed["id"])
        body = convert_work.inventory_body(record, SCHEMA)
        plan = convert_work.inventory_plan(self.project.kernel_queues, body)
        self.project.kernel_queues.append("work", plan["body"], "host",
                                          id=plan["id"], refs=plan["refs"])
        output = io.StringIO()
        with patch.dict(os.environ, {"MIZU_CONFIG": str(self.file)}):
            with contextlib.redirect_stdout(output):
                code = work_view.main([self.project.name, "--terminal-rows"])
        self.assertEqual(code, 0)
        self.assertEqual(output.getvalue(), "")
        forged = {
            "role": "worker", "source": "work_item",
            "event": f"work_item:{seed['id']}:{record['rev']}",
            "digest": work_receipts.digest(body), "acknowledged_at": ACK,
        }
        result = work_receipts.report(
            [], [forged], {"worker": {"actions": ["done"], "sources": "own"}})
        self.assertFalse(result["supported"])
        self.assertEqual(result["coverage"], "incomplete")
        self.assertIn("cannot be established", result["error"])

    def test_terminal_rows_rejects_other_view_modes(self):
        cases = (
            ["--item", "wi_" + "a" * 32],
            ["--catalog"],
            ["--inventory-summary"],
            ["--changes"],
        )
        for extra in cases:
            with self.subTest(extra=extra):
                error = io.StringIO()
                with patch.dict(os.environ, {"MIZU_CONFIG": str(self.file)}):
                    with contextlib.redirect_stderr(error):
                        code = work_view.main(
                            [self.project.name, "--terminal-rows", *extra])
                self.assertEqual(code, 1)
                self.assertIn("cannot be combined", error.getvalue())

    def test_producer_output_feeds_the_receipt_cli(self):
        snapshot = self.snapshot()
        seed = self.store.create(actor="worker", idempotency_key="receipts-pipeline",
                                 title="Receipt pipeline")["record"]["work_item"]
        bind_delivery(self.project, seed["id"], snapshot["id"])
        self.store.transition(seed["id"], expected_rev=3, status="done", actor="worker",
                              reason="Done", snapshot_id=snapshot["id"])
        _, messages = convert_work.chain_plan(self.project.root, seed["id"], SCHEMA)
        for message in messages:
            self.project.kernel_queues.append(
                "work", message["body"], "host", id=message["id"],
                refs=message.get("refs", []))
        output = io.StringIO()
        with patch.dict(os.environ, {"MIZU_CONFIG": str(self.file)}):
            with contextlib.redirect_stdout(output):
                code = work_view.main([self.project.name, "--terminal-rows"])
        self.assertEqual(code, 0)
        rows = [json.loads(line) for line in output.getvalue().splitlines()]
        self.assertEqual(len(rows), 1)
        with tempfile.TemporaryDirectory(prefix="mizu-pipeline-") as temporary:
            root = Path(temporary)
            roles = {
                "worker": {"actions": ["done"], "sources": "own"},
                "reviewer": {"actions": ["done"], "sources": "any"},
                "reporter": {"actions": ["dropped"], "sources": "any"},
            }
            plan = work_receipts.plan(rows, [], roles, ACK)
            self.assertTrue(plan["supported"])
            self.assertEqual(len(plan["receipts"]), 2)
            terminals = root / "terminals.jsonl"
            terminals.write_text(output.getvalue(), encoding="utf-8")
            receipts = root / "receipts.jsonl"
            receipts.write_text(
                "\n".join(json.dumps(receipt) for receipt in plan["receipts"]) + "\n",
                encoding="utf-8")
            roles_path = root / "roles.json"
            roles_path.write_text(json.dumps(roles), encoding="utf-8")
            report_output = io.StringIO()
            with contextlib.redirect_stdout(report_output):
                code = work_receipts.main([
                    "--terminals", str(terminals),
                    "--receipts", str(receipts),
                    "--roles", str(roles_path)])
        self.assertEqual(code, 0)
        result = json.loads(report_output.getvalue())
        self.assertTrue(result["supported"])
        self.assertEqual(result["roles"]["worker"]["acknowledged_count"], 1)
        self.assertEqual(result["roles"]["reviewer"]["acknowledged_count"], 1)
        self.assertEqual(result["roles"]["reporter"]["pending_count"], 0)

    def test_reader_matches_store_event_acknowledgements(self):
        snapshot = self.snapshot()
        seed = self.store.create(actor="worker", idempotency_key="receipts-parity",
                                 title="Receipt parity")["record"]["work_item"]
        bind_delivery(self.project, seed["id"], snapshot["id"])
        self.store.transition(seed["id"], expected_rev=3, status="done", actor="worker",
                              reason="Done", snapshot_id=snapshot["id"])
        record = self.store.get(seed["id"])
        identity = f"work_item:{seed['id']}:{record['rev']}"
        pending = work_item_events.pending(self.store, "worker", ("done",), sources="own")
        event = next(item for item in pending["events"] if item["event"] == identity)
        work_item_events.acknowledge(self.store, "worker", [event])
        worker = work_item_events.pending(self.store, "worker", ("done",), sources="own")
        reviewer = work_item_events.pending(self.store, "reviewer", ("done",), sources="any")
        self.assertEqual((worker["pending"], worker["acknowledged"]), (0, 1))
        self.assertEqual((reviewer["pending"], reviewer["acknowledged"]), (1, 0))
        closed = work_item_events.closed_page(self.store, self.config.roles, limit=10)
        row = next(item for item in closed["items"] if item["id"] == seed["id"])
        store_acks = row["event_acknowledgements"]
        self.assertEqual(store_acks, {"reviewer": False, "worker": True})
        _, messages = convert_work.chain_plan(self.project.root, seed["id"], SCHEMA)
        queue_rows = [
            {"seq": index + 1, "id": message["id"], "author": "host", "at": ACK,
             "queue": "work", "removed": False, "body": message["body"],
             "refs": message.get("refs", [])}
            for index, message in enumerate(messages)]
        produced = work_view.terminal_rows(
            queue_rows, SCHEMA,
            snapshot_lookup=lambda snapshot_id: self.project.snapshots.binding(snapshot_id))
        self.assertEqual(len(produced), 1)
        receipt = work_receipts.build_receipt("worker", produced[0]["payload"], ACK)
        reader_roles = {
            name: {"actions": list(role.work_item_events),
                   "sources": role.work_item_sources}
            for name, role in self.config.roles.items()}
        result = work_receipts.report(produced, [receipt], reader_roles)
        self.assertTrue(result["supported"])
        for role, acknowledged in store_acks.items():
            lane = result["roles"][role]["acknowledged" if acknowledged else "pending"]
            self.assertIn(identity, lane)
        self.assertEqual(
            (result["roles"]["worker"]["pending_count"],
             result["roles"]["worker"]["acknowledged_count"]), (0, 1))
        self.assertEqual(
            (result["roles"]["reviewer"]["pending_count"],
             result["roles"]["reviewer"]["acknowledged_count"]), (1, 0))
        self.assertEqual(result["roles"]["reporter"]["pending_count"], 0)
        self.assertNotIn("reporter", store_acks)

    def test_dropped_reader_and_planner_match_store_acknowledgements(self):
        seed = self.store.create(actor="worker", idempotency_key="receipts-dropped",
                                 title="Dropped parity")["record"]["work_item"]
        self.store.transition(seed["id"], expected_rev=1, status="dropped",
                              actor="worker", reason="Dropped")
        record = self.store.get(seed["id"])
        identity = f"work_item:{seed['id']}:{record['rev']}"
        pending = work_item_events.pending(
            self.store, "reporter", ("dropped",), sources="any")
        event = next(item for item in pending["events"] if item["event"] == identity)
        work_item_events.acknowledge(self.store, "reporter", [event])
        reporter = work_item_events.pending(
            self.store, "reporter", ("dropped",), sources="any")
        worker = work_item_events.pending(self.store, "worker", ("done",), sources="own")
        self.assertEqual((reporter["pending"], reporter["acknowledged"]), (0, 1))
        self.assertEqual((worker["pending"], worker["acknowledged"]), (0, 0))
        closed = work_item_events.closed_page(self.store, self.config.roles, limit=10)
        row = next(item for item in closed["items"] if item["id"] == seed["id"])
        self.assertEqual(row["event_acknowledgements"], {"reporter": True})
        _, messages = convert_work.chain_plan(self.project.root, seed["id"], SCHEMA)
        queue_rows = [
            {"seq": index + 1, "id": message["id"], "author": "host", "at": ACK,
             "queue": "work", "removed": False, "body": message["body"],
             "refs": message.get("refs", [])}
            for index, message in enumerate(messages)]
        produced = work_view.terminal_rows(
            queue_rows, SCHEMA,
            snapshot_lookup=lambda snapshot_id: self.project.snapshots.binding(snapshot_id))
        self.assertEqual(len(produced), 1)
        self.assertEqual(produced[0]["payload"]["status"], "dropped")
        reader_roles = {
            name: {"actions": list(role.work_item_events),
                   "sources": role.work_item_sources}
            for name, role in self.config.roles.items()}
        plan = work_receipts.plan(produced, [], reader_roles, ACK)
        self.assertTrue(plan["supported"])
        self.assertEqual([receipt["role"] for receipt in plan["receipts"]],
                         ["reporter"])
        result = work_receipts.report(produced, plan["receipts"], reader_roles)
        self.assertTrue(result["supported"])
        self.assertIn(identity, result["roles"]["reporter"]["acknowledged"])
        self.assertEqual(result["roles"]["reporter"]["acknowledged_count"], 1)
        self.assertEqual(result["roles"]["worker"]["pending_count"], 0)
        self.assertEqual(result["roles"]["reviewer"]["pending_count"], 0)
        self.assertNotIn("worker", row["event_acknowledgements"])
        self.assertNotIn("reviewer", row["event_acknowledgements"])

    def test_reopened_completion_has_no_current_receipt_lane(self):
        snapshot = self.snapshot()
        seed = self.store.create(actor="worker", idempotency_key="receipts-reopened",
                                 title="Reopened receipt")["record"]["work_item"]
        bind_delivery(self.project, seed["id"], snapshot["id"])
        self.store.transition(seed["id"], expected_rev=3, status="done", actor="worker",
                              reason="Done", snapshot_id=snapshot["id"])
        identity = f"work_item:{seed['id']}:4"

        def rows():
            _, messages = convert_work.chain_plan(self.project.root, seed["id"], SCHEMA)
            return [{"seq": index + 1, "id": message["id"], "author": "host",
                     "at": ACK, "queue": "work", "removed": False,
                     "body": message["body"],
                     "refs": message.get("refs", [])}
                    for index, message in enumerate(messages)]

        produced = work_view.terminal_rows(
            rows(), SCHEMA,
            snapshot_lookup=lambda snapshot_id: self.project.snapshots.binding(snapshot_id))
        self.assertEqual(len(produced), 1)
        self.assertEqual(produced[0]["payload"]["status"], "done")
        for role, sources in (("worker", "own"), ("reviewer", "any")):
            pending = work_item_events.pending(
                self.store, role, ("done",), sources=sources)
            event = next(item for item in pending["events"] if item["event"] == identity)
            work_item_events.acknowledge(self.store, role, [event])
            self.assertEqual(work_item_events.pending(
                self.store, role, ("done",), sources=sources)["pending"], 0)

        reopened = self.store.reopen(seed["id"], expected_rev=4,
                                     reason="Challenge the completion", actor="operator")
        self.assertEqual(reopened["status"], "open")
        self.assertEqual(self.store.get(seed["id"])["status"], "open")
        self.assertNotIn(seed["id"], [
            row["id"] for row in work_item_events.closed_page(
                self.store, self.config.roles, limit=10)["items"]])
        for role, sources in (("worker", "own"), ("reviewer", "any")):
            pending = work_item_events.pending(
                self.store, role, ("done",), sources=sources)
            self.assertEqual((pending["pending"], pending["acknowledged"]), (0, 0))

        after = work_view.terminal_rows(
            rows(), SCHEMA,
            snapshot_lookup=lambda snapshot_id: self.project.snapshots.binding(snapshot_id))
        self.assertEqual(after, [])
        reader_roles = {name: {"actions": list(role.work_item_events),
                               "sources": role.work_item_sources}
                        for name, role in self.config.roles.items()}
        plan = work_receipts.plan(after, [], reader_roles, ACK)
        self.assertTrue(plan["supported"])
        self.assertEqual(plan["receipts"], [])
        stale = work_receipts.build_receipt("worker", produced[0]["payload"], ACK)
        result = work_receipts.report(after, [stale], reader_roles)
        self.assertFalse(result["supported"])
        self.assertEqual(result["coverage"], "incomplete")
        self.assertIn("cannot be established", result["error"])

    def test_receipt_pipeline_survives_store_retirement(self):
        snapshot = self.snapshot()
        seed = self.store.create(actor="worker", idempotency_key="receipts-retired",
                                 title="Retired store receipt")["record"]["work_item"]
        bind_delivery(self.project, seed["id"], snapshot["id"])
        self.store.transition(seed["id"], expected_rev=3, status="done", actor="worker",
                              reason="Done", snapshot_id=snapshot["id"])
        dropped = self.store.create(actor="worker", idempotency_key="receipts-retired-drop",
                                    title="Retired dropped receipt")["record"]["work_item"]
        self.store.transition(dropped["id"], expected_rev=1, status="dropped",
                              actor="worker", reason="Not needed")
        messages = []
        for item in (seed["id"], dropped["id"]):
            messages.extend(convert_work.chain_plan(self.project.root, item, SCHEMA)[1])
        rows = [{"seq": index + 1, "id": message["id"], "author": "host",
                 "at": ACK, "queue": "work", "removed": False,
                 "body": message["body"], "refs": message.get("refs", [])}
                for index, message in enumerate(messages)]
        reader_roles = {name: {"actions": list(role.work_item_events),
                               "sources": role.work_item_sources}
                        for name, role in self.config.roles.items()}

        def pipeline():
            produced = work_view.terminal_rows(
                rows, SCHEMA,
                snapshot_lookup=lambda snapshot_id: self.project.snapshots.binding(snapshot_id))
            plan = work_receipts.plan(produced, [], reader_roles, ACK)
            report = work_receipts.report(produced, plan["receipts"], reader_roles)
            return produced, plan, report

        before = pipeline()
        self.assertEqual({row["payload"]["status"] for row in before[0]},
                         {"done", "dropped"})
        self.assertEqual(len(before[0]), 2)
        self.assertTrue(before[1]["supported"])
        self.assertEqual(len(before[1]["receipts"]), 3)
        self.assertTrue(before[2]["supported"])

        with retired_store(self.project):
            after = pipeline()

        self.assertEqual(after, before)
        self.assertEqual(after[2]["roles"]["worker"]["acknowledged_count"], 1)
        self.assertEqual(after[2]["roles"]["reviewer"]["acknowledged_count"], 1)
        self.assertEqual(after[2]["roles"]["reporter"]["acknowledged_count"], 1)
        self.assertEqual(after[2]["roles"]["reporter"]["pending_count"], 0)

    def test_reader_matches_a_converted_done_chain(self):
        snapshot = self.snapshot()
        seed = self.store.create(actor="worker", idempotency_key="receipts-done",
                                 title="Receipt route")["record"]["work_item"]
        bind_delivery(self.project, seed["id"], snapshot["id"])
        self.store.transition(seed["id"], expected_rev=3, status="done", actor="worker",
                              reason="Done", snapshot_id=snapshot["id"])
        record = self.store.get(seed["id"])
        _, messages = convert_work.chain_plan(self.project.root, seed["id"], SCHEMA)
        item_event = messages[0]["body"]
        terminal_body = next(
            row["body"] for row in messages
            if row["body"]["kind"] == "transition"
            and row["body"]["status"] == "done"
            and row["body"]["rev"] == record["rev"])
        self.assertEqual(item_event["creator"], "worker")
        queue_rows = [
            {"seq": index + 1, "id": message["id"], "author": "host", "at": ACK,
             "queue": "work", "removed": False, "body": message["body"],
             "refs": message.get("refs", [])}
            for index, message in enumerate(messages)]
        produced = work_view.terminal_rows(
            queue_rows, SCHEMA,
            snapshot_lookup=lambda snapshot_id: self.project.snapshots.binding(snapshot_id))
        self.assertEqual(produced, [{"payload": terminal_body, "creator": "worker"}])
        receipt = work_receipts.build_receipt("worker", produced[0]["payload"], ACK)
        subscriptions = {
            "worker": {"actions": ["done"], "sources": "own"},
            "reviewer": {"actions": ["done"], "sources": "any"},
            "reporter": {"actions": ["dropped"], "sources": "any"},
        }
        result = work_receipts.report(produced, [receipt], subscriptions)
        self.assertTrue(result["supported"])
        event = f"work_item:{seed['id']}:{record['rev']}"
        self.assertEqual(result["roles"]["worker"]["acknowledged"], [event])
        self.assertEqual(result["roles"]["reviewer"]["pending"], [event])
        self.assertEqual(result["roles"]["reporter"]["pending"], [])
