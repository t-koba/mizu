"""Stage-3 proof: the first live writer appends a replayable work-item seed."""
import json
import sys
import tomllib
import unittest
from pathlib import Path

import support  # noqa: F401
from support import DevelopmentWorkFixture
from mizu.errors import Denied
from mizu.kernel.queue_query import query_queue

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = tomllib.loads(
    (ROOT / "examples" / "development" / "queues.toml").read_text(encoding="utf-8")
)["queues"]["work"]["schema"]
sys.path.insert(0, str(ROOT / "examples" / "development"))
import convert_work
import work_view
import work_writer


class SeedWriterTests(DevelopmentWorkFixture):
    def messages(self):
        return work_view.read_global_messages(
            lambda query: query_queue(
                self.project.kernel_queues, query["queue"], "operator",
                query=query["query"], cursor=query.get("cursor")),
            pages=4,
        )

    def test_seed_matches_store_create_and_exact_retry_is_idempotent(self):
        stored = self.project.work_items.create(
            actor="worker", idempotency_key="seed-key", title="Seed title",
            origin="insight:123", description="Seed description",
            scope="Seed scope",
        )["record"]["work_item"]
        kwargs = dict(
            actor="worker", idempotency_key="seed-key", title="Seed title",
            origin="insight:123", description="Seed description",
            scope="Seed scope", now=stored["created_at"],
        )
        written = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, **kwargs)
        self.assertEqual(written["item"], stored)
        self.assertEqual(written["message"]["author"], "role:worker")
        expected_body = convert_work.chain_body(
            stored, stored["id"], 1, "item", SCHEMA, creator="worker")
        expected_body.pop("created_at")
        self.assertEqual(written["message"]["body"], expected_body)

        retry = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, **kwargs)
        self.assertEqual(retry["message"], written["message"])
        rows = self.messages()
        self.assertEqual([row["id"] for row in rows], [written["message"]["id"]])

        view = work_view.project(rows, SCHEMA)[0]
        self.assertEqual(view["item"], stored["id"])
        self.assertEqual(view["kind"], "item")
        self.assertEqual(view["rev"], 1)
        self.assertEqual(view["status"], "open")
        self.assertEqual(view["title"], stored["title"])
        self.assertEqual(view["creator"], "worker")
        self.assertEqual(json.loads(view["origin"]), stored["origin"])
        self.assertEqual(view["body"], stored["description"])
        self.assertEqual(view["scope"], stored["scope"])
        self.assertEqual(view["created_at"], stored["created_at"])

    def test_conflicting_retry_fails_closed(self):
        work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="conflict", title="First",
            now="2035-01-01T00:00:00+00:00")
        with self.assertRaises(Denied):
            work_writer.append_seed(
                self.project.kernel_queues, SCHEMA, actor="worker",
                idempotency_key="conflict", title="Second",
                now="2035-01-01T00:00:01+00:00")

    def test_invalid_seed_fails_before_append(self):
        before = self.project.kernel_queues._stored_head("work")
        with self.assertRaises(convert_work.ConversionError):
            work_writer.append_seed(
                self.project.kernel_queues, SCHEMA, actor="worker",
                idempotency_key="bad", title="")
        self.assertEqual(self.project.kernel_queues._stored_head("work"), before)


if __name__ == "__main__":
    unittest.main()
