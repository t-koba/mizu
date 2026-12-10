"""Stage-3 proof: the live writer appends replayable work-item seeds and transitions."""
import json
import sys
import tomllib
import unittest
from pathlib import Path

import support  # noqa: F401
from support import DevelopmentWorkFixture, bind_delivery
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


class WorkWriterTests(DevelopmentWorkFixture):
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

    def make_snapshot(self, run):
        captured = self.project.snapshots.capture_files(self.project.workspace)
        verification = {"passed": True, "code_digest": captured["code_digest"], "run": run}
        snapshot = self.project.snapshots.create(
            captured, goal="Goal", state="State", run=run, outcome="done",
            summary="Snapshot", verification=verification)
        self.project.snapshots.publish(snapshot)
        return snapshot

    def test_delivery_binding_matches_store_and_replays(self):
        stored_seed = self.project.work_items.create(
            actor="worker", idempotency_key="binding-key", title="Binding title",
            description="Binding description", scope="Binding scope",
        )["record"]["work_item"]
        stored_doing = self.project.work_items.transition(
            stored_seed["id"], expected_rev=1, status="doing", actor="worker")
        snapshot = self.make_snapshot("binding-run")
        stored_binding = bind_delivery(self.project, stored_seed["id"],
                                       snapshot["id"], expected_rev=2)
        self.assertEqual(stored_binding["rev"], 3)

        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="binding-key", title="Binding title",
            description="Binding description", scope="Binding scope",
            now=stored_seed["created_at"])
        previous = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker", now=stored_doing["updated_at"])
        previous = work_view.project(self.messages(), SCHEMA)[0]
        binding = work_writer.append_binding(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker",
            snapshot={"id": snapshot["id"], "code_digest": snapshot["code_digest"]},
            now=stored_binding["updated_at"])

        expected_body = convert_work.chain_body(
            stored_binding, stored_seed["id"], 3, "transition", SCHEMA,
            previous=stored_doing, status="doing")
        self.assertEqual(binding["message"]["body"], expected_body)
        self.assertEqual(binding["message"]["author"], "role:worker")
        self.assertEqual(binding["message"]["refs"], [doing["message"]["id"]])
        self.assertEqual(binding["record"]["updated_at"],
                         binding["message"]["at"])

        lookup = lambda key: ({"id": snapshot["id"], "code_digest": snapshot["code_digest"]}
                              if key == snapshot["id"] else None)
        view = work_view.project(self.messages(), SCHEMA, snapshot_lookup=lookup)[0]
        self.assertEqual((view["rev"], view["status"], view["holder"]),
                         (3, "doing", "role:worker"))
        self.assertEqual(view["delivery_schema"], 1)
        self.assertEqual(json.loads(view["delivery"]), stored_binding["delivery"])

        retry = work_writer.append_binding(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker",
            snapshot={"id": snapshot["id"], "code_digest": snapshot["code_digest"]},
            now="2036-01-01T00:00:00+00:00")
        self.assertEqual(retry["message"], binding["message"])
        self.assertEqual(retry["record"], binding["record"])

    def test_delivery_binding_refuses_invalid_requests_before_append(self):
        stored_seed = self.project.work_items.create(
            actor="worker", idempotency_key="binding-invalid", title="Binding invalid",
            description="Binding invalid",
        )["record"]["work_item"]
        self.project.work_items.transition(
            stored_seed["id"], expected_rev=1, status="doing", actor="worker")
        snapshot = self.make_snapshot("binding-invalid-run")
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="binding-invalid", title="Binding invalid",
            description="Binding invalid", now=stored_seed["created_at"])
        previous = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker")
        previous = work_view.project(self.messages(), SCHEMA)[0]
        before = len(self.messages())
        common = dict(previous=previous, previous_event_id=doing["message"]["id"],
                      expected_rev=2)
        with self.assertRaisesRegex(convert_work.ConversionError, "current holder"):
            work_writer.append_binding(
                self.project.kernel_queues, SCHEMA, actor="reviewer",
                snapshot={"id": snapshot["id"], "code_digest": snapshot["code_digest"]},
                **common)
        with self.assertRaisesRegex(convert_work.ConversionError, "projection is invalid"):
            work_writer.append_binding(
                self.project.kernel_queues, SCHEMA, actor="worker",
                snapshot={"id": "bad", "code_digest": snapshot["code_digest"]},
                **common)
        self.assertEqual(len(self.messages()), before)

        binding = work_writer.append_binding(
            self.project.kernel_queues, SCHEMA, actor="worker",
            snapshot={"id": snapshot["id"], "code_digest": snapshot["code_digest"]},
            **common)
        previous = work_view.project(self.messages(), SCHEMA, snapshot_lookup=lambda key: (
            {"id": snapshot["id"], "code_digest": snapshot["code_digest"]}
            if key == snapshot["id"] else None))[0]
        before = len(self.messages())
        with self.assertRaisesRegex(convert_work.ConversionError,
                                    "already has a delivery binding"):
            work_writer.append_binding(
                self.project.kernel_queues, SCHEMA, previous=previous,
                previous_event_id=binding["message"]["id"], expected_rev=3,
                actor="worker",
                snapshot={"id": snapshot["id"], "code_digest": snapshot["code_digest"]})
        self.assertEqual(len(self.messages()), before)

    def test_transition_matches_store_and_replays(self):
        stored_seed = self.project.work_items.create(
            actor="worker", idempotency_key="transition-key",
            title="Transition title", origin="insight:456",
            description="Transition description", scope="Transition scope",
        )["record"]["work_item"]
        stored_current = self.project.work_items.transition(
            stored_seed["id"], expected_rev=1, status="doing",
            actor="worker", reason="start work",
        )
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="transition-key", title="Transition title",
            origin="insight:456", description="Transition description",
            scope="Transition scope", now=stored_seed["created_at"],
        )
        previous = work_view.project(self.messages(), SCHEMA)[0]
        written = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker", reason="start work",
            now=stored_current["updated_at"],
        )
        expected_body = convert_work.chain_body(
            stored_current, stored_seed["id"], 2, "transition", SCHEMA,
            previous=stored_seed, status="doing", reason="start work",
        )
        self.assertEqual(written["message"]["body"], expected_body)
        self.assertEqual(written["message"]["author"], "role:worker")
        self.assertEqual(written["message"]["refs"], [seed["message"]["id"]])

        current = work_view.project(self.messages(), SCHEMA)[0]
        self.assertEqual(current["rev"], 2)
        self.assertEqual(current["status"], "doing")
        self.assertEqual(current["holder"], "role:worker")
        self.assertEqual(current["reason"], "start work")
        self.assertEqual(current["title"], stored_current["title"])
        self.assertEqual(current["body"], stored_current["description"])
        self.assertEqual(current["scope"], stored_current["scope"])
        self.assertEqual(current["created_at"], stored_current["created_at"])

        self.assertEqual(written["record"]["updated_at"],
                         written["message"]["at"])
        retry = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker", reason="start work",
            now="2036-01-01T00:00:00+00:00",
        )
        self.assertEqual(retry["message"], written["message"])
        self.assertEqual(retry["record"], written["record"])
        self.assertEqual(len(self.messages()), 2)

    def test_open_transition_matches_store_scope_change(self):
        stored_seed = self.project.work_items.create(
            actor="worker", idempotency_key="open-key", title="Open title",
            scope="Initial scope",
        )["record"]["work_item"]
        stored_doing = self.project.work_items.transition(
            stored_seed["id"], expected_rev=1, status="doing",
            actor="worker", reason="start",
        )
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="open-key", title="Open title",
            scope="Initial scope", now=stored_seed["created_at"],
        )
        doing_view = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=doing_view,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker", reason="start",
            now=stored_doing["updated_at"],
        )
        stored_open = self.project.work_items.transition(
            stored_seed["id"], expected_rev=2, status="open", actor="worker",
            reason="narrow scope", scope="Narrowed scope",
        )
        current = work_view.project(self.messages(), SCHEMA)[0]
        written = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=current,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            status="open", actor="worker", reason="narrow scope",
            scope="Narrowed scope", now=stored_open["updated_at"],
        )
        expected_body = convert_work.chain_body(
            stored_open, stored_seed["id"], 3, "transition", SCHEMA,
            previous=stored_doing, status="open", reason="narrow scope",
        )
        self.assertEqual(written["message"]["body"], expected_body)
        opened = work_view.project(self.messages(), SCHEMA)[0]
        self.assertEqual(opened["rev"], 3)
        self.assertEqual(opened["status"], "open")
        self.assertIsNone(opened.get("holder"))
        self.assertEqual(opened["scope"], "Narrowed scope")
        self.assertEqual(opened["reason"], "narrow scope")

    def test_blank_transition_reason_fails_before_append(self):
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="blank-reason", title="Blank reason")
        previous = work_view.project(self.messages(), SCHEMA)[0]
        before = self.project.kernel_queues._stored_head("work")
        for reason in ("", "   ", "\x00bad"):
            with self.subTest(reason=reason), self.assertRaises(
                    convert_work.ConversionError):
                work_writer.append_transition(
                    self.project.kernel_queues, SCHEMA, previous=previous,
                    previous_event_id=seed["message"]["id"], expected_rev=1,
                    status="doing", actor="worker", reason=reason)
        self.assertEqual(self.project.kernel_queues._stored_head("work"), before)

    def test_scope_change_without_reason_fails_before_append(self):
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="scope", title="Scope", scope="Initial scope")
        previous = work_view.project(self.messages(), SCHEMA)[0]
        before = self.project.kernel_queues._stored_head("work")
        with self.assertRaises(convert_work.ConversionError):
            work_writer.append_transition(
                self.project.kernel_queues, SCHEMA, previous=previous,
                previous_event_id=seed["message"]["id"], expected_rev=1,
                status="doing", actor="worker", scope="Changed scope")
        self.assertEqual(self.project.kernel_queues._stored_head("work"), before)

    def test_deadline_wait_matches_store_and_replays(self):
        at = "2035-01-01T00:00:00+00:00"
        stored_seed = self.project.work_items.create(
            actor="worker", idempotency_key="wait-key", title="Wait title",
            scope="Wait scope",
        )["record"]["work_item"]
        stored_doing = self.project.work_items.transition(
            stored_seed["id"], expected_rev=1, status="doing",
            actor="worker", reason="start", wait={"kind": "deadline", "at": at},
        )
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="wait-key", title="Wait title",
            scope="Wait scope", now=stored_seed["created_at"],
        )
        doing_view = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=doing_view,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker", reason="start",
            now=stored_doing["updated_at"],
        )
        current = work_view.project(self.messages(), SCHEMA)[0]
        written = work_writer.append_wait(
            self.project.kernel_queues, SCHEMA, previous=current,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker", wait={"kind": "deadline", "at": at},
            now=stored_doing["updated_at"],
        )
        _, messages = convert_work.chain_plan(
            self.project.root, stored_seed["id"], SCHEMA)
        expected = next(message["body"] for message in messages
                        if message["body"]["kind"] == "wait")
        self.assertEqual(written["message"]["body"], expected)
        self.assertEqual(written["message"]["refs"], [doing["message"]["id"]])

        waited = work_view.project(self.messages(), SCHEMA)[0]
        self.assertEqual(waited["rev"], 2)
        self.assertEqual(waited["status"], "doing")
        self.assertEqual(waited["holder"], "role:worker")
        self.assertEqual(waited["wait"], {"kind": "deadline", "at": at})

        self.assertEqual(written["record"]["updated_at"],
                         written["message"]["at"])
        retry = work_writer.append_wait(
            self.project.kernel_queues, SCHEMA, previous=current,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker", wait={"kind": "deadline", "at": at},
            now="2036-01-01T00:00:00+00:00",
        )
        self.assertEqual(retry["message"], written["message"])
        self.assertEqual(retry["record"], written["record"])
        self.assertEqual(len(self.messages()), 3)

    def test_blocked_inline_wait_matches_store_and_replays(self):
        at = "2035-01-01T00:00:00+00:00"
        stored_seed = self.project.work_items.create(
            actor="worker", idempotency_key="blocked-key", title="Blocked title",
            scope="Blocked scope",
        )["record"]["work_item"]
        stored_doing = self.project.work_items.transition(
            stored_seed["id"], expected_rev=1, status="doing",
            actor="worker", reason="start",
        )
        stored_blocked = self.project.work_items.transition(
            stored_seed["id"], expected_rev=2, status="blocked",
            actor="worker", reason="blocked",
            wait={"kind": "deadline", "at": at},
        )
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="blocked-key", title="Blocked title",
            scope="Blocked scope", now=stored_seed["created_at"],
        )
        doing_view = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=doing_view,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker", reason="start",
            now=stored_doing["updated_at"],
        )
        current = work_view.project(self.messages(), SCHEMA)[0]
        written = work_writer.append_blocked(
            self.project.kernel_queues, SCHEMA, previous=current,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker", reason="blocked",
            wait={"kind": "deadline", "at": at},
            now=stored_blocked["updated_at"],
        )
        _, messages = convert_work.chain_plan(
            self.project.root, stored_seed["id"], SCHEMA)
        expected_transition = next(
            message["body"] for message in messages
            if message["body"]["kind"] == "transition"
            and message["body"]["rev"] == 3)
        expected_wait = next(
            message["body"] for message in messages
            if message["body"]["kind"] == "wait"
            and message["body"]["rev"] == 3)
        body = dict(written["message"]["body"])
        inline = body.pop("wait")
        self.assertEqual(body, expected_transition)
        self.assertEqual(inline, expected_wait["body"])

        waited = work_view.project(self.messages(), SCHEMA)[0]
        self.assertEqual(waited["rev"], 3)
        self.assertEqual(waited["status"], "blocked")
        self.assertEqual(waited["holder"], "role:worker")
        self.assertEqual(waited["wait"], {"kind": "deadline", "at": at})
        self.assertEqual(waited["reason"], "blocked")

        self.assertEqual(written["record"]["updated_at"],
                         written["message"]["at"])
        retry = work_writer.append_blocked(
            self.project.kernel_queues, SCHEMA, previous=current,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker", reason="blocked",
            wait={"kind": "deadline", "at": at},
            now="2036-01-01T00:00:00+00:00",
        )
        self.assertEqual(retry["message"], written["message"])
        self.assertEqual(retry["record"], written["record"])
        self.assertEqual(len(self.messages()), 3)

    def test_wait_rejects_bad_shape_and_holder_before_append(self):
        at = "2035-01-01T00:00:00+00:00"
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="wait-bad", title="Wait bad")
        open_view = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=open_view,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker")
        previous = work_view.project(self.messages(), SCHEMA)[0]
        before = self.project.kernel_queues._stored_head("work")
        for wait in ({"kind": "code_change"}, {"kind": "deadline"},
                     {"kind": "deadline", "at": at, "extra": 1},
                     {"kind": "deadline", "at": 123}):
            with self.subTest(wait=wait), self.assertRaises(
                    convert_work.ConversionError):
                work_writer.append_wait(
                    self.project.kernel_queues, SCHEMA, previous=previous,
                    previous_event_id=doing["message"]["id"], expected_rev=2,
                    actor="worker", wait=wait)
        with self.assertRaises(convert_work.ConversionError):
            work_writer.append_wait(
                self.project.kernel_queues, SCHEMA, previous=previous,
                previous_event_id=doing["message"]["id"], expected_rev=2,
                actor="other", wait={"kind": "deadline", "at": at})
        self.assertEqual(self.project.kernel_queues._stored_head("work"), before)

    def test_blocked_rejects_wrong_state_holder_and_kind_before_append(self):
        at = "2035-01-01T00:00:00+00:00"
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="blocked-bad", title="Blocked bad")
        open_view = work_view.project(self.messages(), SCHEMA)[0]
        before = self.project.kernel_queues._stored_head("work")
        with self.assertRaises(convert_work.ConversionError):
            work_writer.append_blocked(
                self.project.kernel_queues, SCHEMA, previous=open_view,
                previous_event_id=seed["message"]["id"], expected_rev=1,
                actor="worker", wait={"kind": "deadline", "at": at})
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=open_view,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker")
        current = work_view.project(self.messages(), SCHEMA)[0]
        with self.assertRaises(convert_work.ConversionError):
            work_writer.append_blocked(
                self.project.kernel_queues, SCHEMA, previous=current,
                previous_event_id=doing["message"]["id"], expected_rev=2,
                actor="other", wait={"kind": "deadline", "at": at})
        for wait in ({"kind": "code_change"}, {"kind": "deadline"},
                     {"kind": "deadline", "at": at, "extra": 1},
                     {"kind": "deadline", "at": 123}):
            with self.subTest(wait=wait), self.assertRaises(
                    convert_work.ConversionError):
                work_writer.append_blocked(
                    self.project.kernel_queues, SCHEMA, previous=current,
                    previous_event_id=doing["message"]["id"], expected_rev=2,
                    actor="worker", wait=wait)
        self.assertEqual(len(self.messages()), 2)

    def test_transition_rejects_stale_revision_before_append(self):
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="stale", title="Stale")
        previous = work_view.project(self.messages(), SCHEMA)[0]
        before = self.project.kernel_queues._stored_head("work")
        with self.assertRaises(convert_work.ConversionError):
            work_writer.append_transition(
                self.project.kernel_queues, SCHEMA, previous=previous,
                previous_event_id=seed["message"]["id"], expected_rev=2,
                status="doing", actor="worker", reason="stale")
        with self.assertRaises(convert_work.ConversionError):
            work_writer.append_transition(
                self.project.kernel_queues, SCHEMA, previous=previous,
                previous_event_id="0" * 32, expected_rev=1,
                status="doing", actor="worker", reason="wrong predecessor")
        self.assertEqual(self.project.kernel_queues._stored_head("work"), before)

    def test_seed_retry_returns_the_committed_timestamp(self):
        first = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="retry-time", title="Retry time",
            now="2035-01-01T00:00:00+00:00")
        retry = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="retry-time", title="Retry time",
            now="2035-01-01T00:00:05+00:00")
        self.assertEqual(retry["item"], first["item"])
        self.assertEqual(retry["item"]["created_at"], first["message"]["at"])
        view = work_view.project(self.messages(), SCHEMA)[0]
        self.assertEqual(view["created_at"], retry["item"]["created_at"])

    def test_seed_rejects_nonstring_origin_before_append(self):
        before = self.project.kernel_queues._stored_head("work")
        with self.assertRaises(convert_work.ConversionError):
            work_writer.append_seed(
                self.project.kernel_queues, SCHEMA, actor="worker",
                idempotency_key="origin", title="Origin", origin={"a": 1})
        self.assertEqual(self.project.kernel_queues._stored_head("work"), before)

    def test_seed_requires_retained_smoke_pairs(self):
        before = self.project.kernel_queues._stored_head("work")
        with self.assertRaises(convert_work.ConversionError):
            work_writer.append_seed(
                self.project.kernel_queues, SCHEMA, actor="worker",
                idempotency_key="smoke", title="Smoke",
                smoke_refs=["a" * 32])
        with self.assertRaises(convert_work.ConversionError):
            work_writer.append_seed(
                self.project.kernel_queues, SCHEMA, actor="worker",
                idempotency_key="smoke", title="Smoke",
                smoke_refs=["a" * 32], root=self.project.root)
        self.assertEqual(self.project.kernel_queues._stored_head("work"), before)

    def test_digit_led_actor_matches_store_identity(self):
        self.assertEqual(
            work_writer._item_id("0abc", "key"),
            self.project.work_items._create_id("0abc", "key"),
        )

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
