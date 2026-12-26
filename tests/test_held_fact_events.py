"""Held review-verdict facts: bounded write, one delivery, explicit acknowledgement.

The fact wakes only the trusted author of the reviewed snapshot. These tests
cover the durable record, per-role routing and acknowledgement contract, the
configuration gates and the event-dispatch admission, plus a completed unit
acknowledging the token shown in its opening.
"""
import copy
import dataclasses
import json
import time

from support import Fixture, ScriptDriver
from mizu import held_fact_events as routing
from mizu.shared_records import ack_handle
from mizu.config import DEFAULT_EVENT_WAKE_KINDS, EVENT_WAKE_KINDS, load
from mizu.errors import ConfigError, Denied, LimitExceeded, ProtocolError
from mizu.fs import canonical, digest, read_json, write_json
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

    def test_unbound_reviews_do_not_wake_authors(self):
        reviewed = source()
        invalid = receipt(reviewed)
        invalid["review"]["run"] = "not-a-run"
        self.assertIsNone(routing.emit(self.project, reviewed, invalid))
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

    def test_acknowledgement_state_expires_with_retained_facts(self):
        for generation in range(220):
            row = self.emit()
            events = self.page("worker")["events"]
            self.assertEqual([event["event"] for event in events], [row["event"]])
            if generation % 3 == 0:
                routing.record_attempt(self.project, "worker", events)
            else:
                routing.record_delivery(self.project, "worker", events)
                routing.acknowledge(self.project, "worker", events)
            state = read_json(self.ack_path())
            retained = {fact["event"] for fact in read_json(
                self.project.root / "held-facts" / "events" / "worker.json")["facts"]}
            for key in ("acked", "seen", "attempted"):
                self.assertLessEqual(len(state[key]), routing.MAX_FACTS)
                self.assertTrue(set(state[key]) <= retained)
            self.assertLessEqual(len(canonical(state)), routing.MAX_ACK_BYTES)
        self.assertEqual(self.page("worker")["events"], [])

    def test_stale_delivered_identity_is_not_retained_after_fact_eviction(self):
        first = self.emit()
        stale = self.page("worker")["events"]
        self.assertEqual(stale[0]["event"], first["event"])
        for _ in range(routing.MAX_FACTS):
            self.emit()
        routing.record_delivery(self.project, "worker", stale)
        state = read_json(self.ack_path(), {"seen": []})
        self.assertNotIn(first["event"], state["seen"])

    def test_pending_count_is_bounded_role_scoped_and_reports_unknown(self):
        roles = tuple(self.config.roles)

        def count(observer="worker", **kwargs):
            return routing.pending_count(self.project, observer, roles=roles, **kwargs)

        self.assertEqual(count(), 0)
        self.emit()
        self.assertEqual(count(), 1)
        self.assertEqual(count("reviewer"), 0)
        self.assertEqual(count(subscribed=False), 0)
        routing.record_delivery(self.project, "worker", self.page("worker")["events"])
        self.assertEqual(count(), 0)
        for _ in range(routing.MAX_FACTS + 2):
            self.emit()
        self.assertEqual(count(), routing.MAX_FACTS)
        # Malformed author state is unknown, never an invented zero or an
        # exception in the finish path.
        write_json(self.project.root / "held-facts" / "events" / "worker.json", {"bad": True})
        self.assertIsNone(count())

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
            event_wakes=("held_fact",)) for name, role in self.config.roles.items()}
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

    def test_malformed_ack_does_not_suppress_an_independent_queue_wake(self):
        self.emit()
        write_json(self.ack_path(), {"schema": 1, "role": "worker",
                                     "acked": ["held_fact:other:0"],
                                     "seen": [], "attempted": []})
        self.project.kernel_queues.append("work", {"kind": "item", "title": "wake"},
                                          "operator")
        engine = Engine(self.config, driver=ScriptDriver())
        state = engine._dispatch_state(self.project, "worker", self.config.roles["worker"],
                                       event_trigger=True)
        self.assertTrue(state["held_fact_unavailable"])
        self.assertEqual(state["held_fact_events"], [])
        self.assertEqual(state["_dispatch"].admission, "queue")
        self.assertTrue(any(row["messages"] for row in state["queues"]))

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
            expected = [{**row, "ack_handle": ack_handle(ctx, row["ack_token"])}
                        for row in ctx.held_fact_events]
            self.assertEqual(opening["held_fact_events"], expected)
            ctx.handle("finish", {"outcome": "wait", "summary": "Handled the verdict", "state": "Handled the verdict",
                                  "next_step": "Continue the remaining work",
                                  "ack_events": [ctx.held_fact_events[0]["ack_token"]]})

        engine.driver = ScriptDriver(work)
        result = engine.run(self.project, "worker")
        self.assertEqual(result["status"], "completed")
        self.assertEqual(len(seen), 1)
        self.assertEqual(read_json(self.ack_path())["acked"], [seen[0]["event"]])
        self.assertEqual(self.page("worker")["events"], [])

    def test_failed_unit_leaves_fact_seen_but_unacknowledged(self):
        row = self.emit()
        engine = Engine(self.config, driver=ScriptDriver())
        seen = []

        def fail(ctx, prompt, *_):
            seen.extend(ctx.held_fact_events)
            expected = [{**item, "ack_handle": ack_handle(ctx, item["ack_token"])}
                        for item in ctx.held_fact_events]
            self.assertEqual(json.loads(prompt)["held_fact_events"], expected)
            raise ProtocolError("observer failed after the handoff")

        engine.driver = ScriptDriver(fail)
        with self.assertRaises(ProtocolError):
            engine.run(self.project, "worker")
        self.assertEqual([item["event"] for item in seen], [row["event"]])
        state = read_json(self.ack_path())
        self.assertEqual(state["seen"], [row["event"]])
        self.assertEqual(state["acked"], [])
        self.assertEqual(state["attempted"], [])
        self.assertEqual(self.page("worker")["events"], [])
        self.assertFalse(_held_fact_due(self.project, "worker", self.config))
        facts = read_json(self.project.root / "held-facts" / "events" / "worker.json")
        self.assertEqual(facts["generation"], row["generation"])
        self.assertEqual([fact["event"] for fact in facts["facts"]], [row["event"]])


class HeldSnapshotFactTests(Fixture):
    """Later publication/CI facts share v1 identities and never break v1 tokens."""

    def authored(self, author="worker", snapshot_id="a" * 64):
        return {"id": snapshot_id, "author": author, "code_digest": "c" * 64}

    def detail(self, kind, snapshot, evidence_id="b" * 64):
        publication_id = "c" * 64 if kind in routing.CI_CONCLUSIONS else None
        return routing.fact_detail(kind, snapshot.get("id", "x"), evidence_id,
                                   publication_id=publication_id)

    def emit_fact(self, snapshot, kind="published", evidence_id="b" * 64):
        publication_id = "c" * 64 if kind in routing.CI_CONCLUSIONS else None
        detail = self.detail(kind, snapshot, evidence_id)
        return routing.emit_snapshot_fact(self.project, snapshot, kind, detail, evidence_id,
                                          publication_id=publication_id)

    def page(self, observer="worker"):
        return routing.delivery(observer, routing.pending(
            self.project, observer, roles=tuple(self.config.roles)))

    def path(self, author="worker"):
        return self.project.root / "held-facts" / "events" / f"{author}.json"

    def ack_path(self, observer="worker"):
        return self.project.root / "held-facts" / "acks" / f"{observer}.json"

    def test_future_wait_wakes_on_review_publication_and_ci_without_registered_wait(self):
        current = self.project.snapshots.get()
        snapshot = self.project.snapshots.create(
            self.project.snapshots.capture_files(self.project.workspace),
            goal=self.project.goal, state="Awaiting external facts", run=None,
            outcome="wait", summary="Park for one day without a registered wait",
            wake_at=time.time() + 86400,
            wake_generation=self.project.control().get("wake_generation", ""),
            author="worker", parent=current["id"])
        self.project.snapshots.publish(snapshot)
        self.assertEqual(self.project.work_items.page_open()["total"], 0)
        seen = []

        def acknowledge_and_park(ctx, *_):
            events = list(ctx.held_fact_events)
            seen.extend(row["event"] for row in events)
            ctx.handle("finish", {
                "outcome": "wait", "wait_seconds": 86400,
                "summary": "Handle the fact and park again",
                "state": "Awaiting the next external fact",
                "ack_events": [row["ack_token"] for row in events]})

        engine = Engine(self.config, driver=ScriptDriver(acknowledge_and_park))
        facts = (("review", "b" * 64), ("published", "c" * 64),
                 ("ci_passed", "d" * 64))
        for kind, evidence_id in facts:
            with self.subTest(kind=kind):
                parked_at = time.time()
                self.assertFalse(should_run(self.project, snapshot, current_time=parked_at,
                                            role_name="worker"))
                if kind == "review":
                    row = routing.emit(
                        self.project, snapshot,
                        receipt(snapshot, receipt_id=evidence_id))
                else:
                    row = self.emit_fact(snapshot, kind, evidence_id)
                self.assertIsNotNone(row)
                self.assertTrue(should_run(self.project, snapshot, current_time=parked_at,
                                           role_name="worker"))
                self.assertEqual(engine._dispatch_state(
                    self.project, "worker", self.config.roles["worker"],
                    event_trigger=True)["_dispatch"].admission, "held_fact")
                result = engine.run(self.project, "worker")
                self.assertEqual(result["status"], "completed")
                self.assertEqual(seen[-1], row["event"])
                snapshot = self.project.snapshots.get()
                self.assertEqual(snapshot["outcome"], "wait")
                self.assertGreater(snapshot["wake_at"] - time.time(), 86000)
                self.assertFalse(should_run(self.project, snapshot, role_name="worker"))
                self.assertEqual(self.page("worker")["events"], [])

    def test_publication_and_ci_facts_name_the_snapshot_and_its_evidence(self):
        snapshot = self.authored()
        facts = []
        for generation, kind in enumerate(("published", "ci_passed", "ci_succeeded", "ci_failed")):
            evidence_id = f"{generation:064x}"
            row = self.emit_fact(snapshot, kind, evidence_id)
            self.assertEqual(row["event"], f"held_fact:worker:{generation}")
            self.assertEqual(row["kind"], kind)
            expected = (f"{kind}:{snapshot['id']}:{'c' * 64}:{evidence_id}"
                        if kind in routing.CI_CONCLUSIONS
                        else f"{kind}:{snapshot['id']}:{evidence_id}")
            self.assertEqual(row["detail"], expected)
            self.assertNotIn("reviewer", row)
            self.assertNotIn("verdict", row)
            self.assertEqual(row["role"], "worker")
            self.assertEqual(row["source"], "held_fact")
            self.assertEqual(row["evidence"], "held-facts/events/worker.json")
            facts.append(row)
        state = read_json(self.path())
        self.assertEqual(state["facts"], facts)
        self.assertEqual(state["last_ci"], facts[-1]["detail"])
        self.assertEqual([row["event"] for row in self.page()["events"]],
                         [row["event"] for row in facts])
        self.assertEqual(self.page("reviewer")["events"], [])
        for broken in (None, facts[1]["detail"], "ci_failed:unbound"):
            write_json(self.path(), {**state, "last_ci": broken})
            self.assertEqual(self.page()["events"], [])

    def test_facts_keep_the_same_delivery_and_acknowledgement_path(self):
        snapshot = self.authored()
        row = self.emit_fact(snapshot)
        delivered = self.page()["events"][0]
        self.assertEqual(delivered["event"], row["event"])
        routing.record_delivery(self.project, "worker", [delivered])
        self.assertEqual(self.page()["events"], [])
        self.assertEqual(read_json(self.ack_path())["seen"], [row["event"]])
        with self.assertRaises(Denied):
            routing.acknowledgement_payload("reviewer", delivered)
        with self.assertRaises(Denied):
            routing.acknowledgement_payload("worker",
                                            {**delivered, "detail": self.detail("published",
                                                                                self.authored(snapshot_id="e" * 64))})
        routing.acknowledge(self.project, "worker", [delivered])
        self.assertEqual(read_json(self.ack_path())["acked"], [row["event"]])

    def test_review_and_snapshot_facts_share_one_monotonic_generation(self):
        reviewed = source()
        review = routing.emit(self.project, reviewed, receipt(reviewed))
        fact = self.emit_fact(self.authored())
        self.assertEqual([review["generation"], fact["generation"]], [0, 1])
        self.assertEqual([row["event"] for row in self.page()["events"]],
                         [review["event"], fact["event"]])
        # An old review token still acknowledges its exact legacy payload.
        legacy_token = digest(canonical({"role": "worker", "payload": review}))
        self.assertEqual(legacy_token, self.page()["events"][0]["ack_token"])
        routing.acknowledge(self.project, "worker", [{**review, "ack_token": legacy_token}])
        self.assertEqual(read_json(self.path())["facts"], [review, fact])
        self.assertEqual(read_json(self.ack_path())["acked"], [review["event"]])
        self.assertEqual([row["event"] for row in self.page()["events"]], [fact["event"]])

    def test_replay_of_one_evidence_identity_is_refused(self):
        snapshot = self.authored()
        first = self.emit_fact(snapshot, "published", "b" * 64)
        self.assertIsNone(self.emit_fact(snapshot, "published", "b" * 64))
        second = self.emit_fact(snapshot, "published", "f" * 64)
        self.assertEqual([first["event"], second["event"]],
                         ["held_fact:worker:0", "held_fact:worker:1"])
        self.assertEqual(len(self.page()["events"]), 2)
        # A review verdict is not deduplicated: its receipt semantics stay v1.
        reviewed = source()
        self.assertIsNotNone(routing.emit(self.project, reviewed, receipt(reviewed)))
        self.assertIsNotNone(routing.emit(self.project, reviewed, receipt(reviewed)))

    def test_evidence_replay_deduplication_expires_with_fact_retention(self):
        snapshot = self.authored()
        evidence_id = "b" * 64
        first = self.emit_fact(snapshot, "published", evidence_id)
        self.assertIsNone(self.emit_fact(snapshot, "published", evidence_id))
        for generation in range(1, routing.MAX_FACTS + 1):
            self.emit_fact(snapshot, "published", f"{generation:064x}")
        retained = read_json(self.path())["facts"]
        self.assertEqual(len(retained), routing.MAX_FACTS)
        self.assertNotIn(first["event"], {row["event"] for row in retained})
        replay = self.emit_fact(snapshot, "published", evidence_id)
        self.assertEqual(replay["generation"], routing.MAX_FACTS + 1)
        self.assertIsNone(self.emit_fact(snapshot, "published", evidence_id))

    def test_authorless_or_unbound_snapshot_facts_are_silent(self):
        for snapshot in (self.authored(author=None), self.authored(author="../escape"),
                         self.authored(snapshot_id="not-a-digest"), {}):
            self.assertIsNone(self.emit_fact(snapshot))
        for kind, detail, evidence_id in (
                ("unknown", self.detail("published", self.authored()), "b" * 64),
                ("published", "published:short:b", "b" * 64),
                ("published", self.detail("published", self.authored(), "f" * 64), "b" * 64),
                ("published", self.detail("published", self.authored()), "bad-id")):
            snapshot = self.authored()
            self.assertIsNone(routing.emit_snapshot_fact(
                self.project, snapshot, kind, detail, evidence_id))
        self.assertFalse(self.path().parent.exists())

    def test_malformed_facts_and_hybrid_rows_fail_closed(self):
        snapshot = self.authored()
        self.emit_fact(snapshot)
        state = read_json(self.path())
        for mutate in (
                lambda row: row.update(kind="unknown"),
                lambda row: row.update(kind="ci_failed"),
                lambda row: row.update(detail="published:not-a-digest:" + "b" * 64),
                lambda row: row.update(generation=7),
                lambda row: row.update(reviewer="reviewer"),
                lambda row: row.pop("detail")):
            with self.subTest(mutate=mutate):
                broken = copy.deepcopy(state)
                mutate(broken["facts"][0])
                write_json(self.path(), broken)
                self.assertEqual(self.page()["events"], [])
                with self.assertRaises(Denied):
                    routing.acknowledgement_payload("worker", routing.delivery(
                        "worker", {"role": "worker", "subscribed": ("held_fact",),
                                   "events": [broken["facts"][0]]})["events"][0])
        # Unreadable state never resets the generation or mints a new identity.
        self.path().write_text("not json")
        self.assertIsNone(self.emit_fact(snapshot))


class HeldSnapshotFactDispatchTests(Fixture):
    def test_a_snapshot_fact_is_admitted_and_acknowledged_by_the_regular_path(self):
        snapshot = {"id": "a" * 64, "author": "worker", "code_digest": "c" * 64}
        detail = routing.fact_detail("ci_passed", snapshot["id"], "b" * 64)
        routing.emit_snapshot_fact(self.project, snapshot, "ci_passed", detail, "b" * 64)
        roles = {name: dataclasses.replace(
            role, daemon=False, interval_seconds=0, calendar="", on_change=False,
            event_wakes=("held_fact",)) for name, role in self.config.roles.items()}
        self.config = dataclasses.replace(self.config, roles=roles)
        self.project.set_control(wake_generation="")
        engine = Engine(self.config, driver=ScriptDriver())
        state = engine._dispatch_state(self.project, "worker", self.config.roles["worker"],
                                       event_trigger=True)
        self.assertEqual(state["_dispatch"].admission, "held_fact")
        self.assertEqual(len(state["held_fact_events"]), 1)
        self.assertEqual(state["held_fact_events"][0]["kind"], "ci_passed")
        seen = []

        def work(ctx, prompt, *_):
            seen.extend(ctx.held_fact_events)
            expected = [{**row, "ack_handle": ack_handle(ctx, row["ack_token"])}
                        for row in ctx.held_fact_events]
            self.assertEqual(json.loads(prompt)["held_fact_events"], expected)
            ctx.handle("finish", {"outcome": "wait", "summary": "Handled the fact",
                                  "state": "Handled the fact", "next_step": "Continue the remaining work",
                                  "ack_events": [ctx.held_fact_events[0]["ack_token"]]})

        engine.driver = ScriptDriver(work)
        result = engine.run(self.project, "worker")
        self.assertEqual(result["status"], "completed")
        self.assertEqual(len(seen), 1)
        ack = self.project.root / "held-facts" / "acks" / "worker.json"
        self.assertEqual(read_json(ack)["acked"], [seen[0]["event"]])
        self.assertEqual(routing.pending(self.project, "worker")["events"], [])
