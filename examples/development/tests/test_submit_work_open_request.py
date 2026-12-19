"""Process-level submit coverage for one exact blocked-to-open request."""
import io
import json
import sys
import tempfile
import tomllib
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

DEVELOPMENT = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(DEVELOPMENT), *sys.path]):
    import submit_work_open_request
    from mizu_development import work_open_requests
    from mizu_development.work_records import ConversionError
    from mizu.errors import Denied
    from mizu.kernel import QueueStore, parse_queues

QUEUES_TOML = (DEVELOPMENT / "queues.toml").read_text(encoding="utf-8")
DECLARATIONS = parse_queues(tomllib.loads(QUEUES_TOML)["queues"])

ITEM = "wi_" + "ab" * 16
REQUEST_ID = "cd" * 16
REASON = "blocked needs operator reopen"


class SubmitCase(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.store = QueueStore(self.root, DECLARATIONS)

    def work_snapshot(self):
        return self.store.read("work", "host", cursor=0)["messages"]

    def results_snapshot(self):
        return self.store.read(work_open_requests.RESULTS, "host", cursor=0)["messages"]

    def test_valid_append_and_exact_retry_without_work_effects(self):
        before_work = self.work_snapshot()
        before_results = self.results_snapshot()
        first = submit_work_open_request.submit(
            self.store, item=ITEM, expected_rev=3, reason=REASON, request_id=REQUEST_ID)
        self.assertEqual(first["queue"], work_open_requests.REQUESTS)
        self.assertEqual(first["id"], REQUEST_ID)
        self.assertEqual(first["author"], "operator")
        self.assertEqual(first["body"], {"item": ITEM, "expected_rev": 3, "reason": REASON})
        self.assertEqual(first["refs"], [])
        stored = self.store.message(REQUEST_ID, "operator")
        self.assertEqual(stored["body"], first["body"])
        self.assertEqual(stored["refs"], [])
        # Exact retry is byte-identical and does not duplicate.
        second = submit_work_open_request.submit(
            self.store, item=ITEM, expected_rev=3, reason=REASON, request_id=REQUEST_ID)
        self.assertEqual(second["id"], first["id"])
        self.assertEqual(second["seq"], first["seq"])
        self.assertEqual(second["body"], first["body"])
        self.assertEqual(second["refs"], first["refs"])
        self.assertEqual(self.work_snapshot(), before_work)
        self.assertEqual(self.results_snapshot(), before_results)
        # Validator is shared, not duplicated: the stored envelope validates.
        self.assertEqual(work_open_requests.check_request(stored)["item"], ITEM)

    def test_conflicting_same_id_retry_refused(self):
        first = submit_work_open_request.submit(
            self.store, item=ITEM, expected_rev=3, reason=REASON, request_id=REQUEST_ID)
        with self.assertRaises(Denied):
            submit_work_open_request.submit(
                self.store, item=ITEM, expected_rev=4, reason=REASON, request_id=REQUEST_ID)
        with self.assertRaises(Denied):
            submit_work_open_request.submit(
                self.store, item=ITEM, expected_rev=3, reason="different reason", request_id=REQUEST_ID)
        stored = self.store.message(REQUEST_ID, "operator")
        self.assertEqual(stored["body"], first["body"])
        self.assertEqual(stored["seq"], first["seq"])

    def test_no_append_grant_denied_without_write(self):
        raw = tomllib.loads(QUEUES_TOML)["queues"]
        raw["work_open_requests"]["write"] = ["host"]
        denied_root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        denied = QueueStore(denied_root, parse_queues(raw))
        with self.assertRaises(Denied):
            submit_work_open_request.submit(
                denied, item=ITEM, expected_rev=3, reason=REASON, request_id=REQUEST_ID)
        # No work-state change or partial request/result write is observable.
        self.assertEqual(denied.read(work_open_requests.REQUESTS, "host", cursor=0)["messages"], [])
        self.assertEqual(denied.read("work", "host", cursor=0)["messages"], [])
        self.assertEqual(denied.read(work_open_requests.RESULTS, "host", cursor=0)["messages"], [])

    def test_invalid_arguments_fail_closed_before_append(self):
        for kwargs in ({"item": "bad", "expected_rev": 3, "reason": REASON, "request_id": REQUEST_ID},
                      {"item": ITEM, "expected_rev": 0, "reason": REASON, "request_id": REQUEST_ID},
                      {"item": ITEM, "expected_rev": 256, "reason": REASON, "request_id": REQUEST_ID},
                      {"item": ITEM, "expected_rev": 3, "reason": "   ", "request_id": REQUEST_ID},
                      {"item": ITEM, "expected_rev": 3, "reason": "x" * 4001, "request_id": REQUEST_ID},
                      {"item": ITEM, "expected_rev": 3, "reason": REASON, "request_id": "short"}):
            with self.subTest(kwargs=kwargs):
                with self.assertRaises(ConversionError):
                    submit_work_open_request.submit(self.store, **kwargs)

    def test_main_conflicting_retry_refused(self):
        submit_work_open_request.submit(
            self.store, item=ITEM, expected_rev=3, reason=REASON, request_id=REQUEST_ID)
        with (patch.object(submit_work_open_request, "open_queues", return_value=self.store),
              redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO())):
            code = submit_work_open_request.main(
                ["demo", "--item", ITEM, "--expected-rev", "4",
                 "--reason", REASON, "--request-id", REQUEST_ID])
        self.assertEqual(code, 1)
        stored = self.store.message(REQUEST_ID, "operator")
        self.assertEqual(stored["body"]["expected_rev"], 3)

    def test_main_without_append_grant_refused(self):
        raw = tomllib.loads(QUEUES_TOML)["queues"]
        raw["work_open_requests"]["write"] = ["host"]
        denied_root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        denied = QueueStore(denied_root, parse_queues(raw))
        with (patch.object(submit_work_open_request, "open_queues", return_value=denied),
              redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO())):
            code = submit_work_open_request.main(
                ["demo", "--item", ITEM, "--expected-rev", "3",
                 "--reason", REASON, "--request-id", REQUEST_ID])
        self.assertEqual(code, 1)

    def test_main_reports_submission_state_without_reopen_claim(self):
        with (patch.object(submit_work_open_request, "open_queues", return_value=self.store),
              redirect_stdout(io.StringIO()) as out):
            code = submit_work_open_request.main(
                ["demo", "--item", ITEM, "--expected-rev", "3",
                 "--reason", REASON, "--request-id", REQUEST_ID])
        self.assertEqual(code, 0)
        payload = json.loads(out.getvalue())
        self.assertEqual(payload, {"project": "demo", "queue": "work_open_requests",
                                   "request_id": REQUEST_ID, "submitted": True})
        self.assertNotIn("reopen", json.dumps(payload).lower())
        self.assertNotIn("opened", json.dumps(payload).lower())


if __name__ == "__main__":
    unittest.main()
