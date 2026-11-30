"""Held review-verdict facts: bounded write, one delivery, explicit acknowledgement.

The fact wakes only the trusted author of the reviewed snapshot. These tests
cover the durable record, per-role routing and acknowledgement contract, the
configuration gates and the event-dispatch admission, plus a completed unit
acknowledging the token shown in its opening.
"""
import dataclasses
import json

from support import Fixture, ScriptDriver
from mizu import held_fact_events as routing
from mizu.config import DEFAULT_EVENT_WAKE_KINDS, EVENT_WAKE_KINDS, load
from mizu.errors import ConfigError, Denied, LimitExceeded
from mizu.fs import read_json, write_json
from mizu.role_admission import _held_fact_due
from mizu.runtime import Engine, should_run
from mizu.services import event_watches


def source(author="worker", snapshot_id="a" * 64):
    record = {"id": snapshot_id}
    if author is not None:
        record["author"] = author
    return record


def receipt(reviewed, verdict="approve", reviewer="reviewer", receipt_id="b" * 64):
    return {"id": receipt_id,
            "review": {"verdict": verdict, "reviewed_snapshot": reviewed["id"],
                       "role": reviewer, "run": "0" * 32}}


class HeldFactWriteTests(Fixture):
    def path(self, author="worker"):
        return self.project.root / "held-facts" / "events" / f"{author}.json"

    def test_emit_records_reviewed_snapshot_reviewer_verdict_and_author(self):
        reviewed = source()
        row = routing.emit(self.project, reviewed, receipt(reviewed))
        self.assertEqual(row["event"], "held_fact:worker:0")
        self.assertEqual(row["source"], "held_fact")
        self.assertEqual(row["role"], "worker")
        self.assertEqual(row["reviewer"], "reviewer")
        self.assertEqual(row["reviewed_snapshot"], reviewed["id"])
        self.assertEqual(row["verdict"], "approve")
        self.assertEqual(row["generation"], 0)
        self.assertEqual(row["evidence"], "held-facts/events/worker.json")
        self.assertNotIn("ack_token", row)
        self.assertEqual(read_json(self.path())["facts"], [row])

    def test_generation_advances_and_facts_are_bounded(self):
        reviewed = source()
        for generation in range(routing.MAX_FACTS + 2):
            row = routing.emit(self.project, reviewed, receipt(reviewed))
            self.assertEqual(row["generation"], generation)
        state = read_json(self.path())
        self.assertEqual(state["generation"], routing.MAX_FACTS + 1)
        self.assertEqual(len(state["facts"]), routing.MAX_FACTS)
        self.assertEqual([row["generation"] for row in state["facts"]],
                         list(range(2, routing.MAX_FACTS + 2)))

    def test_no_author_system_snapshot_is_ignored(self):
        for author in (None, "../escape"):
            reviewed = source(author=author)
            self.assertIsNone(routing.emit(self.project, reviewed, receipt(reviewed)))
        self.assertFalse(self.path().parent.exists())

    def test_unbound_or_unreadable_fact_state_never_resets_generation(self):
        reviewed = source()
        self.assertEqual(routing.emit(self.project, reviewed, receipt(reviewed))["generation"], 0)
        self.path().write_text("not json")
        self.assertIsNone(routing.emit(self.project, reviewed, receipt(reviewed)))
        self.path().write_text("not json")
        self.assertEqual(routing.pending(self.project, "worker")["events"], [])


class HeldFactRoutingTests(Fixture):
    def setUp(self):
        super().setUp()
        self.reviewed = source()

    def emit(self, **kw):
        return routing.emit(self.project, self.reviewed, receipt(self.reviewed, **kw))

    def page(self, observer, *, roles=None, subscribed=True):
        return routing.delivery(observer, routing.pending(
            self.project, observer,
            roles=tuple(self.config.roles if roles is None else roles),
            subscribed=subscribed))

    def ack_path(self, observer="worker"):
        return self.project.root / "held-facts" / "acks" / f"{observer}.json"

    def test_one_delivery_per_author_then_explicit_ack(self):
        row = self.emit()
        page = self.page("worker")
        self.assertEqual(len(page["events"]), 1)
        delivered = page["events"][0]
        self.assertEqual(delivered["event"], row["event"])
        self.assertEqual(delivered, self.page("worker")["events"][0])
        self.assertFalse(self.ack_path().exists())
        routing.record_delivery(self.project, "worker", [delivered])
        self.assertEqual(self.page("worker")["events"], [])
        self.assertEqual(read_json(self.ack_path())["seen"], [row["event"]])
        # A replayed token cannot acknowledge a different, newer fact.
        newer = self.emit(verdict="changes_requested")
        routing.acknowledge(self.project, "worker", [delivered])
        self.assertEqual(self.page("worker")["events"][0]["event"], newer["event"])
        self.assertEqual(read_json(self.ack_path())["acked"], [row["event"]])
        selected = self.page("worker")["events"]
        routing.acknowledge(self.project, "worker", selected)
        self.assertEqual(self.page("worker")["events"], [])
        self.assertEqual(read_json(self.ack_path())["acked"],
                         [row["event"], newer["event"]])
        self.assertFalse(self.ack_path("reviewer").exists())

    def test_only_the_named_author_receives_the_fact(self):
        self.emit()
        self.assertEqual(self.page("worker")["events"], self.page("worker")["events"])
        self.assertEqual(self.page("reviewer")["events"], [])
        self.assertEqual(self.page("worker", roles=())["events"], [])
        self.assertEqual(self.page("worker", subscribed=False)["events"], [])

    def test_a_role_does_not_receive_its_own_review_of_its_own_snapshot(self):
        self.emit(reviewer="worker")
        self.assertEqual(self.page("worker")["events"], [])

    def test_ack_requires_a_valid_observer_bound_token(self):
        row = self.emit()
        delivered = self.page("worker")["events"][0]
        with self.assertRaises(Denied):
            routing.acknowledge(self.project, "worker", [{**delivered, "verdict": "changes_requested"}])
        with self.assertRaises(Denied):
            routing.acknowledgement_payload("reviewer", delivered)
        with self.assertRaises(Denied):
            routing.acknowledgement_payload("worker", {**delivered, "ack_token": "0" * 64})
        self.assertEqual(self.page("worker")["events"][0], delivered)
        routing.record_attempt(self.project, "worker", [delivered])
        self.assertEqual(self.page("worker")["events"], [])
        self.assertEqual(read_json(self.ack_path())["attempted"], [row["event"]])

    def test_malformed_ack_state_fails_closed(self):
        self.emit()
        path = self.ack_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        write_json(path, {"schema": 1, "role": "worker", "acked": ["held_fact:worker:00"],
                          "seen": [], "attempted": []})
        with self.assertRaises(Denied):
            self.page("worker")
        write_json(path, {"schema": 1, "role": "worker", "acked": ["held_fact:other:0"],
                          "seen": [], "attempted": []})
        with self.assertRaises(Denied):
            self.page("worker")
        path.write_bytes(b"x" * (routing.MAX_ACK_BYTES + 1))
        with self.assertRaises((Denied, LimitExceeded, ValueError)):
            self.page("worker")

    def test_malformed_fact_row_fails_closed_without_delivery(self):
        self.emit()
        fact_path = self.project.root / "held-facts" / "events" / "worker.json"
        state = read_json(fact_path)
        state["facts"][0]["verdict"] = "unknown"
        write_json(fact_path, state)
        self.assertEqual(self.page("worker")["events"], [])
        fact_path.write_text("not json")
        self.assertEqual(self.page("worker")["events"], [])

    def test_default_and_config_gates(self):
        self.assertIn("held_fact", EVENT_WAKE_KINDS)
        self.assertIn("held_fact", DEFAULT_EVENT_WAKE_KINDS)
        self.emit()
        original = self.file.read_text()
        for extra, expected in (("held_fact_wake = false", 0),
                                ("held_fact_wake = true", 1),
                                ('event_wakes = ["wait"]', 0)):
            with self.subTest(extra=extra):
                self.file.write_text(original.replace(
                    "[roles.worker]", "[roles.worker]\n" + extra))
                config = load(self.file)
                role = config.roles["worker"]
                subscribed = (getattr(role, "held_fact_wake", True)
                              and "held_fact" in role.event_wakes)
                self.assertEqual(len(self.page("worker", subscribed=subscribed)["events"]),
                                 expected)
        self.file.write_text(original.replace(
            "[roles.worker]", "[roles.worker]\nheld_fact_wake = \"false\""))
        with self.assertRaises(ConfigError):
            load(self.file)

    def test_event_dispatch_admits_only_a_subscriber_with_a_new_fact(self):
        roles = {name: dataclasses.replace(
            role, daemon=False, interval_seconds=0, calendar="", on_change=False,
            work_item_events=(), event_wakes=("held_fact",)) for name, role in self.config.roles.items()}
        self.config = dataclasses.replace(self.config, roles=roles)
        self.project.set_control(wake_generation="")
        self.emit()
        engine = Engine(self.config, driver=ScriptDriver())
        state = engine._dispatch_state(self.project, "worker", self.config.roles["worker"],
                                       event_trigger=True)
        self.assertEqual(state["_dispatch"].admission, "held_fact")
        self.assertEqual(len(state["held_fact_events"]), 1)
        routing.record_delivery(self.project, "worker", state["held_fact_events"])
        self.assertEqual(engine._dispatch_state(
            self.project, "worker", self.config.roles["worker"],
            event_trigger=True)["skip"]["skipped"], "no-event")
        self.emit(verdict="changes_requested")
        self.assertEqual(engine._dispatch_state(
            self.project, "worker", self.config.roles["worker"],
            event_trigger=True)["_dispatch"].admission, "held_fact")
        roles["worker"] = dataclasses.replace(roles["worker"], held_fact_wake=False)
        self.config = dataclasses.replace(self.config, roles=roles)
        self.assertEqual(engine._dispatch_state(
            self.project, "worker", self.config.roles["worker"],
            event_trigger=True)["skip"]["skipped"], "no-event")

    def test_watch_hint_and_daemon_admission_follow_the_role_gate(self):
        self.emit()
        hint = str(self.project.root / "held-facts" / "events")
        roles = dict(self.config.roles)
        event_role = dataclasses.replace(roles["worker"], daemon=False,
                                         interval_seconds=0, calendar="")
        watches_config = dataclasses.replace(self.config,
                                             roles={**roles, "worker": event_role})
        self.assertIn(hint, event_watches(watches_config, self.project)["worker"])
        snapshot = self.project.snapshots.get()
        self.assertTrue(should_run(self.project, snapshot, role_name="worker",
                                   config=self.config))
        opt_out = dataclasses.replace(event_role, held_fact_wake=False)
        watches_config = dataclasses.replace(self.config,
                                             roles={**roles, "worker": opt_out})
        self.assertNotIn(hint, event_watches(watches_config, self.project).get("worker", []))
        opt_out_config = dataclasses.replace(self.config,
                                             roles={**roles, "worker": opt_out})
        self.assertTrue(_held_fact_due(self.project, "worker", self.config))
        self.assertFalse(_held_fact_due(self.project, "worker", opt_out_config))

    def test_completed_unit_acknowledges_the_delivered_token(self):
        self.emit()
        engine = Engine(self.config, driver=ScriptDriver())
        seen = []

        def work(ctx, prompt, *_):
            seen.extend(ctx.held_fact_events)
            opening = json.loads(prompt)
            self.assertEqual(opening["held_fact_events"], ctx.held_fact_events)
            ctx.handle("finish", {"outcome": "wait", "summary": "Handled the verdict", "state": "Handled the verdict",
                                  "ack_events": [ctx.held_fact_events[0]["ack_token"]]})

        engine.driver = ScriptDriver(work)
        result = engine.run(self.project, "worker")
        self.assertEqual(result["status"], "completed")
        self.assertEqual(len(seen), 1)
        self.assertEqual(read_json(self.ack_path())["acked"], [seen[0]["event"]])
        self.assertEqual(self.page("worker")["events"], [])
