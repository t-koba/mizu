"""Named, durable failure events for config-controlled reaction.

A terminal failure produces a bounded, named fact that routes like any other
event. This file covers emission, bounded reads, observer delivery, the
acknowledgement contract and event-trigger admission. The configured
reaction uses the fact without changing control state.
"""
import dataclasses
import datetime as dt
import json
import time
from unittest import mock

from support import Fixture, ScriptDriver
from mizu import dispatch_evidence, failure_events as routing
from mizu.config import EVENT_WAKE_KINDS, load
from mizu.errors import ConfigError, Denied, LimitExceeded, MissingFinish, ProtocolError
from mizu.fs import digest, read_json, write_json
from mizu.runtime import Engine
from mizu.run_health import (
    FAILURE_EVENT_KIND, MAX_ERROR_TEXT, MAX_FAILURE_EVENT_BYTES,
    MAX_MISSING_FINISH_EVENT_BYTES, MAX_MISSING_FINISH_GENERATION, MAX_UNIT_CHARS,
    MISSING_FINISH_EVENT_KIND, SUCCESS_EVENT_KIND, emit_failure_event,
    emit_missing_finish_event, emit_success_event, observed_facts,
    read_failure_event, read_missing_finish_event, read_success_event,
)
from mizu.runtime import _record_health_failure, _record_missing_finish_only


def reaction(after=3, scope="project"):
    return {"scope": scope, "after": after, "seconds": 300, "end_role": ""}


class FailureEventTests(Fixture):

    def test_emit_writes_named_bounded_fact(self):
        event = emit_failure_event(self.project, "worker", "run-1",
                                   ProtocolError("boom"))
        stored = read_json(self.project.root / "health" / "events" /
                           "worker.json")
        self.assertEqual(stored, event)
        self.assertEqual(stored["kind"], FAILURE_EVENT_KIND)
        self.assertEqual(stored["role"], "worker")
        self.assertEqual(stored["unit"], "run-1")
        self.assertEqual(stored["error_class"], "ProtocolError")
        self.assertEqual(stored["error"], "boom")
        self.assertIn("at", stored)
        self.assertEqual(stored["generation"], 0)

    def test_emission_from_failure_paths(self):
        _record_health_failure(self.project, "worker", "run-1",
                               ProtocolError("terminal"), reaction())
        event = read_failure_event(self.project, "worker")
        self.assertEqual(event["kind"], FAILURE_EVENT_KIND)
        self.assertEqual(event["unit"], "run-1")
        self.assertEqual(event["error_class"], "ProtocolError")
        # Below the configured threshold, no reaction pause.
        self.assertFalse(self.project.control()["paused"])

    def test_suppressed_missing_finish_also_emits(self):
        from mizu.errors import MissingFinish
        _record_missing_finish_only(self.project, "worker", "run-2",
                                    MissingFinish(configured=2, used=2,
                                                  counts_as_failure=False))
        event = read_failure_event(self.project, "worker")
        self.assertEqual(event["unit"], "run-2")
        self.assertEqual(event["error_class"], "MissingFinish")

    def test_generation_increments_per_role_and_is_isolated(self):
        emit_failure_event(self.project, "worker", "r1", ProtocolError("one"))
        second = emit_failure_event(self.project, "worker", "r2",
                                    ProtocolError("two"))
        self.assertEqual(second["generation"], 1)
        other = emit_failure_event(self.project, "reviewer", "r3",
                                   ProtocolError("three"))
        self.assertEqual(other["generation"], 0)
        self.assertEqual(read_failure_event(self.project, "worker")["generation"], 1)

    def test_error_text_and_unit_are_bounded(self):
        event = emit_failure_event(self.project, "worker", "u" * 500,
                                   ProtocolError("x" * 5000))
        self.assertEqual(len(event["error"]), MAX_ERROR_TEXT)
        self.assertEqual(len(event["unit"]), MAX_UNIT_CHARS)

    def test_explicit_time_is_honoured(self):
        event = emit_failure_event(self.project, "worker", "run-1",
                                   ProtocolError("boom"), at="2026-01-01T00:00:00Z")
        self.assertEqual(event["at"], "2026-01-01T00:00:00Z")

    def test_reader_fails_closed_on_unknown_kind_or_wrong_role(self):
        path = self.project.root / "health" / "events" / "worker.json"
        write_json(path, {"kind": "other", "role": "worker", "error_class": "X",
                          "error": "e", "unit": "u", "at": "t", "generation": 0})
        self.assertIsNone(read_failure_event(self.project, "worker"))

    def test_reader_fails_closed_on_unbounded_fields(self):
        path = self.project.root / "health" / "events" / "worker.json"
        write_json(path, {"kind": FAILURE_EVENT_KIND, "role": "worker",
                          "error_class": "X", "error": "e" * (MAX_ERROR_TEXT + 1),
                          "unit": "u", "at": "t", "generation": 0})
        self.assertIsNone(read_failure_event(self.project, "worker"))
        write_json(path, {"kind": FAILURE_EVENT_KIND, "role": "worker",
                          "error_class": "X", "error": "e", "unit": "u",
                          "at": "t", "generation": -1})
        self.assertIsNone(read_failure_event(self.project, "worker"))

    def test_reader_fails_closed_on_malformed_and_oversized(self):
        path = self.project.root / "health" / "events" / "worker.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("not json")
        self.assertIsNone(read_failure_event(self.project, "worker"))
        path.write_bytes(b"x" * (MAX_FAILURE_EVENT_BYTES + 1))
        self.assertIsNone(read_failure_event(self.project, "worker"))

    def test_unsafe_role_name_never_writes(self):
        self.assertIsNone(emit_failure_event(self.project, "../escape", "r",
                                             ProtocolError("boom")))
        self.assertIsNone(read_failure_event(self.project, "../escape"))
        events_dir = self.project.root / "health" / "events"
        self.assertFalse(events_dir.exists() or
                         (self.project.root / "health" / "escape.json").exists())

    def test_unreadable_existing_record_never_resets_generation(self):
        for _ in range(3):
            self.assertIsNotNone(emit_failure_event(
                self.project, "worker", "r", ProtocolError("boom")))
        self.assertEqual(read_failure_event(self.project, "worker")["generation"], 2)
        path = self.project.root / "health" / "events" / "worker.json"
        path.write_text("not json")
        self.assertIsNone(emit_failure_event(
            self.project, "worker", "r", ProtocolError("boom")))
        self.assertNotIn((FAILURE_EVENT_KIND, "worker"), observed_facts(self.project))
        path.unlink()
        path.symlink_to(path.parent / "missing-target.json")
        self.assertIsNone(emit_failure_event(
            self.project, "worker", "r", ProtocolError("boom")))
        self.assertNotIn((FAILURE_EVENT_KIND, "worker"), observed_facts(self.project))


EXISTING_KINDS = ("queue", "wait", "ci",
                  "operator", "ready_work", "code", "held_fact")


class FailureEventRoutingTests(Fixture):
    """One durable fact per source, delivered only to subscribing observers."""

    def subscribe(self, observer, wakes):
        roles = dict(self.config.roles)
        roles[observer] = dataclasses.replace(roles[observer], event_wakes=wakes)
        self.config = dataclasses.replace(self.config, roles=roles)
        return self.config.roles[observer]

    def page(self, observer, *, roles=None):
        role = self.config.roles[observer]
        return routing.delivery(observer, routing.pending(
            self.project, observer, roles=tuple(self.config.roles if roles is None else roles),
            subscribed="unit_failure" in role.event_wakes))

    def ack_path(self, observer):
        return self.project.root / "health" / "events" / "acks" / f"{observer}.json"

    def test_config_accepts_only_known_unique_kinds(self):
        self.assertEqual(set(EVENT_WAKE_KINDS), set(EXISTING_KINDS) | {"unit_failure"})
        original = self.file.read_text()
        for value, ok in (('["unit_failure"]', True),
                          ('["unit_failure", "code"]', True),
                          ('["unit_failure", "unit_failure"]', False),
                          ('["unit_failure", "bogus"]', False)):
            with self.subTest(value=value):
                self.file.write_text(original.replace(
                    "[roles.worker]", '[roles.worker]\nevent_wakes = ' + value))
                if ok:
                    self.assertEqual(load(self.file).roles["worker"].event_wakes,
                                     tuple(json.loads(value)))
                else:
                    with self.assertRaises(ConfigError):
                        load(self.file)

    def test_selected_observer_sees_one_bounded_fact_and_unselected_sees_none(self):
        emit_failure_event(self.project, "worker", "run-1", ProtocolError("boom" * 500),
                           at="2026-01-01T00:00:00Z")
        self.subscribe("reviewer", ("unit_failure",))
        self.subscribe("reporter", ())
        page = self.page("reviewer")
        self.assertEqual(len(page["events"]), 1)
        row = page["events"][0]
        self.assertEqual(row["source"], "unit_failure")
        self.assertEqual(row["event"], "unit_failure:worker:0")
        self.assertEqual(row["role"], "worker")
        self.assertEqual(row["unit"], "run-1")
        self.assertEqual(row["error_class"], "ProtocolError")
        self.assertEqual(row["error"], ("boom" * 500)[:MAX_ERROR_TEXT])
        self.assertEqual(len(row["error"]), MAX_ERROR_TEXT)
        self.assertEqual(row["at"], "2026-01-01T00:00:00Z")
        self.assertEqual(row["generation"], 0)
        self.assertEqual(row["evidence"], "health/events/worker.json")
        self.assertEqual(len(row["ack_token"]), 64)
        self.assertEqual(self.page("reporter")["events"], [])

    def test_a_role_never_routes_its_own_failure_to_itself(self):
        emit_failure_event(self.project, "worker", "r1", ProtocolError("boom"))
        self.subscribe("worker", ("unit_failure",))
        self.assertEqual(self.page("worker")["events"], [])

    def test_repeated_observation_is_stable_until_explicit_acknowledgement(self):
        emit_failure_event(self.project, "worker", "run-1", ProtocolError("boom"))
        self.subscribe("reviewer", ("unit_failure",))
        first = self.page("reviewer")["events"]
        self.assertEqual(first, self.page("reviewer")["events"])
        self.assertEqual(first, self.page("reviewer")["events"])
        routing.acknowledge(self.project, "reviewer", first)
        self.assertEqual(self.page("reviewer")["events"], [])
        self.assertEqual(read_json(self.ack_path("reviewer"))["acked"], {"worker": 0})
        # Replaying the same token after a new fact must not ack that new fact.
        emit_failure_event(self.project, "worker", "run-2", ProtocolError("again"))
        routing.acknowledge(self.project, "reviewer", first)
        self.assertEqual(self.page("reviewer")["events"][0]["generation"], 1)
        self.assertEqual(read_json(self.ack_path("reviewer"))["acked"], {"worker": 0})

    def test_ack_advances_only_the_selected_observer_and_source(self):
        emit_failure_event(self.project, "worker", "r1", ProtocolError("one"))
        emit_failure_event(self.project, "searcher", "r2", ProtocolError("two"))
        for name in ("reviewer", "reporter"):
            self.subscribe(name, ("unit_failure",))
        page = self.page("reviewer")
        self.assertEqual({row["role"] for row in page["events"]}, {"worker", "searcher"})
        worker = next(row for row in page["events"] if row["role"] == "worker")
        routing.acknowledge(self.project, "reviewer", [worker])
        self.assertEqual(read_json(self.ack_path("reviewer"))["acked"], {"worker": 0})
        self.assertFalse(self.ack_path("reporter").exists())
        self.assertEqual({row["role"] for row in self.page("reviewer")["events"]}, {"searcher"})
        self.assertEqual({row["role"] for row in self.page("reporter")["events"]},
                         {"worker", "searcher"})
        with self.assertRaises(Denied):
            routing.acknowledge(self.project, "reviewer", [{**worker, "role": "searcher"}])

    def test_unbounded_event_time_fails_closed(self):
        path = self.project.root / "health" / "events" / "worker.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        write_json(path, {"kind": FAILURE_EVENT_KIND, "role": "worker", "unit": "r1",
                          "error_class": "ProtocolError", "error": "boom",
                          "at": "t" * (MAX_UNIT_CHARS + 1), "generation": 0})
        self.subscribe("reviewer", ("unit_failure",))
        with self.assertRaises(Denied):
            self.page("reviewer")

    def test_empty_delivery_takes_no_record_lock(self):
        with mock.patch.object(routing, "record_lock") as lock:
            routing.record_delivery(self.project, "reviewer", [])
        lock.assert_not_called()
        self.assertFalse(self.ack_path("reviewer").exists())

    def test_legacy_ack_state_upgrades_on_delivery(self):
        emit_failure_event(self.project, "worker", "r1", ProtocolError("boom"))
        self.subscribe("reviewer", ("unit_failure",))
        path = self.ack_path("reviewer")
        path.parent.mkdir(parents=True, exist_ok=True)
        write_json(path, {"schema": 1, "role": "reviewer", "acked": {}})
        row = self.page("reviewer")["events"][0]
        routing.record_delivery(self.project, "reviewer", [row])
        state = read_json(path)
        self.assertEqual(state, {"schema": 3, "role": "reviewer",
                                 "acked": {}, "seen": {"worker": 0}, "attempted": {}})
        self.assertEqual(self.page("reviewer")["events"], [])

    def test_malformed_ack_state_fails_closed(self):
        emit_failure_event(self.project, "worker", "r1", ProtocolError("boom"))
        self.subscribe("reviewer", ("unit_failure",))
        path = self.ack_path("reviewer")
        path.parent.mkdir(parents=True, exist_ok=True)
        write_json(path, {"schema": 1, "role": "reviewer", "acked": {"worker": "0"}})
        with self.assertRaises(Denied):
            self.page("reviewer")
        path.write_bytes(b"x" * (routing.MAX_ACK_BYTES + 1))
        with self.assertRaises((Denied, LimitExceeded)):
            self.page("reviewer")

    def test_event_trigger_admits_only_a_subscriber_with_a_new_fact(self):
        self.project.set_control(wake_generation="")
        roles = {name: dataclasses.replace(
            role, daemon=False, interval_seconds=0, calendar="", on_change=False,
            event_wakes=()) for name, role in self.config.roles.items()}
        self.config = dataclasses.replace(self.config, roles=roles)
        emit_failure_event(self.project, "worker", "r1", ProtocolError("boom"))
        engine = Engine(self.config, driver=ScriptDriver())
        state = engine._dispatch_state(self.project, "reviewer", self.config.roles["reviewer"],
                                       event_trigger=True)
        self.assertEqual(state["skip"]["skipped"], "no-event")
        roles["reviewer"] = dataclasses.replace(roles["reviewer"],
                                                event_wakes=("unit_failure",))
        engine.config = dataclasses.replace(self.config, roles=roles)
        state = engine._dispatch_state(self.project, "reviewer", engine.config.roles["reviewer"],
                                       event_trigger=True)
        self.assertNotIn("skip", state)
        self.assertEqual(state["_dispatch"].admission, "unit_failure")
        routing.acknowledge(self.project, "reviewer", state["failure_events"])
        self.assertEqual(engine._dispatch_state(
            self.project, "reviewer", engine.config.roles["reviewer"],
            event_trigger=True)["skip"]["skipped"], "no-event")

    def test_selected_fact_reaches_opening_and_finish_acknowledges_it(self):
        emit_failure_event(self.project, "worker", "r1", ProtocolError("boom"))
        self.subscribe("reviewer", ("unit_failure",))
        seen = []

        def dispose(context, prompt, profile):
            seen.append(json.loads(prompt)["failure_events"])
            context.handle("finish", {"outcome": "wait", "next_step": "Continue the work", "summary": "Observed a failure",
                                      "state": "Next: watch for another failure",
                                      "ack_events": [seen[0][0]["ack_handle"]]})

        engine = Engine(self.config, driver=ScriptDriver(dispose))
        self.assertEqual(engine.run(self.project, "reviewer")["status"], "completed")
        self.assertEqual(seen[0][0]["event"], "unit_failure:worker:0")
        self.assertEqual(read_json(self.ack_path("reviewer"))["acked"], {"worker": 0})

    def test_run_without_a_token_does_not_acknowledge(self):
        emit_failure_event(self.project, "worker", "r1", ProtocolError("boom"))
        self.subscribe("reviewer", ("unit_failure",))
        engine = Engine(self.config, driver=ScriptDriver())
        self.assertEqual(engine.run(self.project, "reviewer")["status"], "completed")
        state = read_json(self.ack_path("reviewer"))
        self.assertEqual(state["acked"], {})
        self.assertEqual(state["seen"], {"worker": 0})
        self.assertEqual(self.page("reviewer")["events"], [])
        self.assertEqual(engine._dispatch_state(
            self.project, "reviewer", engine.config.roles["reviewer"],
            event_trigger=True)["skip"]["skipped"], "no-event")
        emit_failure_event(self.project, "worker", "r2", ProtocolError("again"))
        self.assertEqual(self.page("reviewer")["events"][0]["event"],
                         "unit_failure:worker:1")

    def test_failed_subscriber_does_not_retrigger_on_same_generation(self):
        emit_failure_event(self.project, "worker", "r1", ProtocolError("boom"))
        self.subscribe("reviewer", ("unit_failure",))

        def fail(context, prompt, profile):
            raise ProtocolError("observer failed")

        engine = Engine(self.config, driver=ScriptDriver(fail))
        with self.assertRaises(ProtocolError):
            engine.run(self.project, "reviewer")
        state = read_json(self.ack_path("reviewer"))
        self.assertEqual(state["acked"], {})
        self.assertEqual(state["seen"], {"worker": 0})
        self.assertEqual(engine._dispatch_state(
            self.project, "reviewer", engine.config.roles["reviewer"],
            event_trigger=True)["skip"]["skipped"], "no-event")
        emit_failure_event(self.project, "worker", "r2", ProtocolError("again"))
        self.assertEqual(engine._dispatch_state(
            self.project, "reviewer", engine.config.roles["reviewer"],
            event_trigger=True)["_dispatch"].admission, "unit_failure")

    def test_pre_handoff_failure_paces_same_generation_without_delivery(self):
        event = emit_failure_event(self.project, "worker", "run-1", ProtocolError("boom"))
        self.subscribe("reviewer", ("unit_failure",))
        row = self.page("reviewer")["events"][0]
        routing.record_attempt(self.project, "reviewer", [row])
        # No retry configured: the same generation stays paced indefinitely.
        self.assertEqual(routing.pending(self.project, "reviewer",
                                         roles=("worker",))["events"], [])
        state = read_json(self.ack_path("reviewer"))
        self.assertEqual(state["schema"], 3)
        self.assertEqual(state["acked"], {})
        self.assertEqual(state["seen"], {})
        self.assertEqual(set(state["attempted"]), {"worker"})
        self.assertEqual(state["attempted"]["worker"]["generation"], 0)
        # The fact still exists; nothing delivered or acknowledged it.
        self.assertEqual(read_failure_event(self.project, "worker")["generation"],
                         event["generation"])

    def test_new_source_generation_admits_after_pacing(self):
        emit_failure_event(self.project, "worker", "r1", ProtocolError("one"))
        self.subscribe("reviewer", ("unit_failure",))
        routing.record_attempt(self.project, "reviewer", self.page("reviewer")["events"])
        self.assertEqual(routing.pending(self.project, "reviewer",
                                         roles=("worker",))["events"], [])
        emit_failure_event(self.project, "worker", "r2", ProtocolError("two"))
        row = routing.pending(self.project, "reviewer", roles=("worker",))["events"][0]
        self.assertEqual(row["event"], "unit_failure:worker:1")
        state = read_json(self.ack_path("reviewer"))
        self.assertEqual(state["attempted"]["worker"]["generation"], 0)
        self.assertEqual(state["acked"], {})
        self.assertEqual(state["seen"], {})

    def test_configured_retry_admits_after_window(self):
        emit_failure_event(self.project, "worker", "r1", ProtocolError("boom"))
        self.subscribe("reviewer", ("unit_failure",))
        start = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
        routing.record_attempt(self.project, "reviewer", self.page("reviewer")["events"],
                               at=start.isoformat())
        at = start.timestamp()
        def pending(t, retry):
            return routing.pending(self.project, "reviewer", roles=("worker",),
                                   current_time=t, retry_seconds=retry)["events"]
        self.assertEqual(pending(at + 30, 60), [])
        self.assertEqual(pending(at + 61, 60)[0]["event"], "unit_failure:worker:0")
        self.assertEqual(pending(at + 61, 0), [])
        self.assertEqual(pending(at + 10_000, 0), [])
        self.assertEqual(pending(float("nan"), 60), [])
        self.assertEqual(pending(at + 61, True), [])

    def test_repeated_attempt_restarts_retry_window_on_same_generation(self):
        emit_failure_event(self.project, "worker", "r1", ProtocolError("boom"))
        self.subscribe("reviewer", ("unit_failure",))
        rows = self.page("reviewer")["events"]
        t0 = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
        t1 = t0 + dt.timedelta(seconds=60)
        routing.record_attempt(self.project, "reviewer", rows, at=t0.isoformat())
        state = read_json(self.ack_path("reviewer"))
        self.assertEqual(state["attempted"]["worker"]["at"], t0.isoformat())
        # A configured retry re-admits; the run fails pre-handoff again on the
        # same source generation. That repeat must restart the spacing window.
        routing.record_attempt(self.project, "reviewer", rows, at=t1.isoformat())
        state = read_json(self.ack_path("reviewer"))
        self.assertEqual(state["attempted"]["worker"],
                         {"generation": 0, "at": t1.isoformat()})
        self.assertEqual(state["acked"], {})
        self.assertEqual(state["seen"], {})
        at = t1.timestamp()
        def pending(t):
            return routing.pending(self.project, "reviewer", roles=("worker",),
                                   current_time=t, retry_seconds=60)["events"]
        self.assertEqual(pending(at + 30), [])
        self.assertEqual(pending(at + 61)[0]["event"], "unit_failure:worker:0")

    def test_out_of_order_earlier_attempt_cannot_shrink_retry_window(self):
        emit_failure_event(self.project, "worker", "r1", ProtocolError("boom"))
        self.subscribe("reviewer", ("unit_failure",))
        rows = self.page("reviewer")["events"]
        t0 = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
        t1 = t0 + dt.timedelta(seconds=60)
        routing.record_attempt(self.project, "reviewer", rows, at=t1.isoformat())
        # A later-arriving but earlier-dated attempt must not move the window
        # backwards, which would re-admit immediately.
        routing.record_attempt(self.project, "reviewer", rows, at=t0.isoformat())
        state = read_json(self.ack_path("reviewer"))
        self.assertEqual(state["attempted"]["worker"]["at"], t1.isoformat())
        at = t0.timestamp()
        self.assertEqual(routing.pending(
            self.project, "reviewer", roles=("worker",),
            current_time=at + 30, retry_seconds=60)["events"], [])

    def test_record_attempt_does_not_mark_delivery(self):
        emit_failure_event(self.project, "worker", "r1", ProtocolError("boom"))
        self.subscribe("reviewer", ("unit_failure",))
        row = self.page("reviewer")["events"][0]
        routing.record_attempt(self.project, "reviewer", [row])
        state = read_json(self.ack_path("reviewer"))
        self.assertEqual(state["acked"], {})
        self.assertEqual(state["seen"], {})
        routing.record_delivery(self.project, "reviewer", [row])
        state = read_json(self.ack_path("reviewer"))
        self.assertEqual(state["acked"], {})
        self.assertEqual(state["seen"], {"worker": 0})
        routing.acknowledge(self.project, "reviewer", [row])
        state = read_json(self.ack_path("reviewer"))
        self.assertEqual(state["acked"], {"worker": 0})
        self.assertEqual(state["seen"], {"worker": 0})
        self.assertEqual(state["attempted"]["worker"]["generation"], 0)

    def test_legacy_schema2_state_reads_and_upgrades_on_attempt(self):
        emit_failure_event(self.project, "worker", "r1", ProtocolError("boom"))
        self.subscribe("reviewer", ("unit_failure",))
        row = self.page("reviewer")["events"][0]
        path = self.ack_path("reviewer")
        path.parent.mkdir(parents=True, exist_ok=True)
        write_json(path, {"schema": 2, "role": "reviewer",
                          "acked": {"worker": 0}, "seen": {}})
        self.assertEqual(self.page("reviewer")["events"], [])
        routing.record_attempt(self.project, "reviewer", [row],
                               at="2026-01-01T00:00:00Z")
        state = read_json(path)
        self.assertEqual(state, {"schema": 3, "role": "reviewer",
                                 "acked": {"worker": 0}, "seen": {},
                                 "attempted": {"worker": {
                                     "generation": 0, "at": "2026-01-01T00:00:00Z"}}})

    def test_malformed_attempt_state_paces_without_raising(self):
        emit_failure_event(self.project, "worker", "r1", ProtocolError("boom"))
        self.subscribe("reviewer", ("unit_failure",))
        path = self.ack_path("reviewer")
        path.parent.mkdir(parents=True, exist_ok=True)
        for attempted in ({"worker": {"generation": "0", "at": "t"}},
                          {"worker": {"generation": 0, "at": "not-a-date"}},
                          []):
            with self.subTest(attempted=attempted):
                write_json(path, {"schema": 3, "role": "reviewer",
                                  "acked": {}, "seen": {}, "attempted": attempted})
                self.assertEqual(routing.pending(
                    self.project, "reviewer", roles=("worker",),
                    current_time=time.time(), retry_seconds=60)["events"], [])

    def test_pre_handoff_failure_paces_opening_fact_without_a_new_admission(self):
        emit_failure_event(self.project, "worker", "r1", ProtocolError("boom"))
        self.subscribe("reviewer", ("unit_failure",))
        driver = ScriptDriver(lambda ctx, prompt, profile=None: ctx.handle(
            "finish", {"outcome": "wait", "next_step": "Continue the work", "summary": "Seen", "state": "Next."}))
        engine = Engine(self.config, driver=driver)

        def fail_projection(*args, **kwargs):
            raise ProtocolError("synthetic pre-handoff projection failure")

        with mock.patch.object(dispatch_evidence, "capture_projection",
                               side_effect=fail_projection) as capture:
            for attempt in range(3):
                if attempt == 0:
                    with self.assertRaises(ProtocolError):
                        engine.run(self.project, "reviewer", event_trigger=True)
                else:
                    self.assertEqual(engine.run(
                        self.project, "reviewer", event_trigger=True)["skipped"], "no-event")
        self.assertEqual(capture.call_count, 1)
        self.assertEqual(driver.calls, [])
        state = read_json(self.ack_path("reviewer"))
        self.assertEqual(state["acked"], {})
        self.assertEqual(state["seen"], {})
        self.assertEqual(state["attempted"]["worker"]["generation"], 0)
        self.assertEqual(read_failure_event(self.project, "worker")["generation"], 0)
        # The observer's own terminal failure is recorded once, not grown by
        # the two later event-triggered runs that found no new fact.
        self.assertEqual(read_failure_event(self.project, "reviewer")["generation"], 0)

    def test_pre_context_materialization_failure_paces_admitted_fact_without_delivery(self):
        emit_failure_event(self.project, "worker", "r1", ProtocolError("boom"))
        self.subscribe("reviewer", ("unit_failure",))
        driver = ScriptDriver()
        engine = Engine(self.config, driver=driver)

        def fail_materialize(*args, **kwargs):
            raise ProtocolError("synthetic pre-context materialization failure")

        with mock.patch.object(self.project.snapshots, "materialize",
                               side_effect=fail_materialize) as materialize:
            for attempt in range(3):
                if attempt == 0:
                    with self.assertRaises(ProtocolError):
                        engine.run(self.project, "reviewer", event_trigger=True)
                else:
                    self.assertEqual(engine.run(
                        self.project, "reviewer", event_trigger=True)["skipped"], "no-event")
        self.assertEqual(materialize.call_count, 1)
        self.assertEqual(driver.calls, [])
        state = read_json(self.ack_path("reviewer"))
        self.assertEqual(state["acked"], {})
        self.assertEqual(state["seen"], {})
        self.assertEqual(state["attempted"]["worker"]["generation"], 0)
        self.assertEqual(read_failure_event(self.project, "worker")["generation"], 0)
        self.assertEqual(read_failure_event(self.project, "reviewer")["generation"], 0)

    def test_successful_handoff_never_records_an_attempt(self):
        emit_failure_event(self.project, "worker", "r1", ProtocolError("boom"))
        self.subscribe("reviewer", ("unit_failure",))

        def fail_after_handoff(context, prompt, profile=None):
            raise ProtocolError("observer failed after the handoff")

        engine = Engine(self.config, driver=ScriptDriver(fail_after_handoff))
        with self.assertRaises(ProtocolError):
            engine.run(self.project, "reviewer")
        state = read_json(self.ack_path("reviewer"))
        self.assertEqual(state["acked"], {})
        self.assertEqual(state["seen"], {"worker": 0})
        self.assertEqual(state["attempted"], {})

    def test_configured_retry_reopens_both_admission_paths(self):
        from mizu.role_admission import _role_events_due
        emit_failure_event(self.project, "worker", "r1", ProtocolError("boom"))
        self.subscribe("reviewer", ("unit_failure",))
        limits = dataclasses.replace(self.config.limits, failure_pause_scope="role",
                                     failure_pause_retry_seconds=60)
        config = dataclasses.replace(self.config, limits=limits)
        self.project.config = config
        engine = Engine(config, driver=ScriptDriver())
        snap = self.project.snapshots.get()
        for seconds, due in ((10, False), (61, True)):
            with self.subTest(seconds=seconds):
                at = (dt.datetime.now(dt.timezone.utc)
                      - dt.timedelta(seconds=seconds)).isoformat()
                write_json(self.ack_path("reviewer"), {
                    "schema": 3, "role": "reviewer", "acked": {}, "seen": {},
                    "attempted": {"worker": {"generation": 0, "at": at}}})
                dispatch = engine._dispatch_state(
                    self.project, "reviewer", config.roles["reviewer"], event_trigger=True)
                self.assertEqual("skip" not in dispatch, due)
                self.assertEqual(_role_events_due(self.project, snap, "reviewer"), due)

    def test_coarse_watch_follows_the_subscription(self):
        from mizu.services import event_watches
        watch = str(self.project.root / "health" / "events")
        self.subscribe("reviewer", ("unit_failure",))
        self.assertIn(watch, event_watches(self.config, self.project)["reviewer"])
        self.subscribe("reviewer", ())
        self.assertNotIn(watch, event_watches(self.config, self.project).get("reviewer", []))


class SignalsDaemonAdmissionTests(Fixture):
    """A settled signals daemon admits on the same fact that wakes it.

    ``_role_events_due`` is the routed-events probe behind ``should_run``.
    It must consult the identical subscription and pending truth used by
    standalone event admission, so a selected daemon admits once on a new
    failure and never re-admits an already-delivered generation.
    """

    def subscribe(self, observer, wakes, *, daemon=False):
        roles = dict(self.config.roles)
        role = roles[observer]
        roles[observer] = dataclasses.replace(
            role, event_wakes=wakes, daemon=daemon,
            daemon_policy="signals" if daemon else role.daemon_policy)
        self.config = dataclasses.replace(self.config, roles=roles)
        self.project.config = self.config
        return self.config.roles[observer]

    def emit_worker_failure(self, unit="r1"):
        emit_failure_event(self.project, "worker", unit, ProtocolError("boom"))

    def delivered(self, observer="reviewer"):
        page = routing.delivery(observer, routing.pending(
            self.project, observer, roles=tuple(self.config.roles),
            subscribed="unit_failure" in self.config.roles[observer].event_wakes))
        routing.record_delivery(self.project, observer, page["events"])
        return page["events"]

    def settle_reviewer(self):
        # Match the control wake digest and use a non-terminal pinned outcome
        # so should_run reaches the routed-events probe rather than an earlier gate.
        from mizu.config import outcome_effects
        role = self.config.roles["reviewer"]
        write_json(self.project.root / "observed" / "reviewer.json", {
            "wake_generation_digest": digest(b"test-wake"), "outcome": "wait",
            "finish_effects": outcome_effects(self.config, role).pin("wait"),
        })

    def test_selected_daemon_admits_on_new_failure(self):
        from mizu.role_admission import _role_events_due, should_run
        self.subscribe("reviewer", ("unit_failure",), daemon=True)
        self.settle_reviewer()
        snap = self.project.snapshots.get()
        self.assertFalse(_role_events_due(self.project, snap, "reviewer"))
        self.assertFalse(should_run(self.project, snap, role_name="reviewer"))
        self.emit_worker_failure()
        self.assertTrue(_role_events_due(self.project, snap, "reviewer"))
        self.assertTrue(should_run(self.project, snap, role_name="reviewer"))

    def test_unselected_role_ignores_the_failure(self):
        from mizu.role_admission import _role_events_due
        self.subscribe("reviewer", (), daemon=True)
        self.emit_worker_failure()
        self.assertFalse(_role_events_due(
            self.project, self.project.snapshots.get(), "reviewer"))

    def test_delivered_generation_does_not_readmit_but_new_one_does(self):
        from mizu.role_admission import _role_events_due
        self.subscribe("reviewer", ("unit_failure",), daemon=True)
        snap = self.project.snapshots.get()
        self.emit_worker_failure("r1")
        self.assertTrue(_role_events_due(self.project, snap, "reviewer"))
        self.delivered()
        self.assertFalse(_role_events_due(self.project, snap, "reviewer"))
        self.emit_worker_failure("r2")
        self.assertTrue(_role_events_due(self.project, snap, "reviewer"))


class MissingFinishFactTests(Fixture):
    """A counted missing-finish adds a bounded fact without touching the others."""

    def missing_finish(self, *, counts_as_failure=True):
        return MissingFinish(configured=2, used=2,
                             counts_as_failure=counts_as_failure)

    def path(self, role="worker"):
        return (self.project.root / "health" / "events" / "missing_finish" /
                f"{role}.json")

    def test_emit_then_read_returns_bounded_record_and_advances_generation(self):
        self.assertIsNone(read_missing_finish_event(self.project, "worker"))
        first = emit_missing_finish_event(self.project, "worker", "run-1",
                                          at="2026-01-01T00:00:00Z")
        self.assertEqual(first, {
            "kind": MISSING_FINISH_EVENT_KIND, "role": "worker", "unit": "run-1",
            "at": "2026-01-01T00:00:00Z", "generation": 0})
        self.assertEqual(read_json(self.path()), first)
        second = emit_missing_finish_event(self.project, "worker", "run-2")
        self.assertEqual(second["generation"], 1)
        self.assertEqual(second["unit"], "run-2")
        self.assertEqual(read_missing_finish_event(self.project, "worker"), second)
        bounded = emit_missing_finish_event(self.project, "worker", "u" * 500)
        self.assertEqual(len(bounded["unit"]), MAX_UNIT_CHARS)
        self.assertEqual(bounded["generation"], 2)
        other = emit_missing_finish_event(self.project, "reviewer", "run-3")
        self.assertEqual(other["generation"], 0)
        self.assertEqual(read_missing_finish_event(self.project, "worker")["generation"], 2)

    def test_event_paths_are_isolated_from_failure_and_success(self):
        emit_failure_event(self.project, "worker", "r1", ProtocolError("boom"))
        emit_success_event(self.project, "worker", "r2")
        emit_missing_finish_event(self.project, "worker", "r3")
        self.assertEqual(read_failure_event(self.project, "worker")["generation"], 0)
        self.assertEqual(read_success_event(self.project, "worker")["generation"], 0)
        self.assertEqual(read_missing_finish_event(self.project, "worker")["generation"], 0)
        self.assertEqual(read_json(self.path())["kind"], MISSING_FINISH_EVENT_KIND)

    def test_only_counted_missing_finish_emits_advance_the_fact(self):
        from mizu.runtime import Engine
        from support import ScriptDriver

        result = Engine(self.config, driver=ScriptDriver()).run(self.project, "worker")
        self.assertEqual(result["status"], "completed")
        self.assertIsNone(read_missing_finish_event(self.project, "worker"))
        _record_health_failure(self.project, "worker", "r1", ProtocolError("terminal"),
                               reaction(after=99))
        self.assertIsNone(read_missing_finish_event(self.project, "worker"))
        _record_missing_finish_only(self.project, "worker", "r2",
                                    self.missing_finish(counts_as_failure=False))
        self.assertEqual(read_missing_finish_event(self.project, "worker")["generation"], 0)
        _record_health_failure(self.project, "worker", "r3",
                               self.missing_finish(counts_as_failure=True),
                               reaction(after=99))
        event = read_missing_finish_event(self.project, "worker")
        self.assertEqual(event["generation"], 1)
        self.assertEqual(event["unit"], "r3")
        # The failure fact and the dedicated streak still count both outcomes.
        self.assertEqual(read_failure_event(self.project, "worker")["generation"], 2)
        health = read_json(self.project.root / "health" / "worker.json")
        self.assertEqual(health["consecutive_missing_finish"], 2)
        self.assertEqual(health["consecutive_failures"], 2)

    def test_observed_facts_includes_missing_finish_beside_other_kinds(self):
        emit_failure_event(self.project, "worker", "r1", ProtocolError("one"))
        emit_failure_event(self.project, "worker", "r2", ProtocolError("two"))
        emit_success_event(self.project, "worker", "r3")
        emit_missing_finish_event(self.project, "worker", "r4")
        emit_missing_finish_event(self.project, "worker", "r5")
        emit_missing_finish_event(self.project, "reviewer", "r6")
        self.assertEqual(observed_facts(self.project), {
            (FAILURE_EVENT_KIND, "worker"): 1,
            (SUCCESS_EVENT_KIND, "worker"): 0,
            (MISSING_FINISH_EVENT_KIND, "worker"): 1,
            (MISSING_FINISH_EVENT_KIND, "reviewer"): 0,
        })

    def test_reader_fails_closed_on_malformed_and_oversized_records(self):
        self.path().parent.mkdir(parents=True, exist_ok=True)
        self.path().write_text("not json")
        self.assertIsNone(read_missing_finish_event(self.project, "worker"))
        self.path().write_bytes(b"x" * (MAX_MISSING_FINISH_EVENT_BYTES + 1))
        self.assertIsNone(read_missing_finish_event(self.project, "worker"))
        valid = {"kind": MISSING_FINISH_EVENT_KIND, "role": "worker", "unit": "r1",
                 "at": "t", "generation": 0}
        for change in ({"kind": "other"}, {"role": "other"},
                       {"unit": "u" * (MAX_UNIT_CHARS + 1)},
                       {"at": 7}, {"generation": -1},
                       {"generation": MAX_MISSING_FINISH_GENERATION + 1},
                       {"generation": True}):
            with self.subTest(change=change):
                write_json(self.path(), {**valid, **change})
                self.assertIsNone(read_missing_finish_event(self.project, "worker"))
                self.assertNotIn((MISSING_FINISH_EVENT_KIND, "worker"),
                                 observed_facts(self.project))

    def test_unsafe_role_name_never_writes(self):
        self.assertIsNone(emit_missing_finish_event(self.project, "../escape", "r"))
        self.assertIsNone(read_missing_finish_event(self.project, "../escape"))
        self.assertFalse(self.path("escape").exists())
        self.assertFalse((self.project.root / "health" / "events" /
                          "missing_finish").exists())

    def test_unreadable_existing_record_never_resets_generation(self):
        for _ in range(3):
            self.assertIsNotNone(emit_missing_finish_event(self.project, "worker", "r"))
        self.assertEqual(read_missing_finish_event(self.project, "worker")["generation"], 2)
        self.path().write_text("not json")
        self.assertIsNone(emit_missing_finish_event(self.project, "worker", "r"))
        self.assertNotIn((MISSING_FINISH_EVENT_KIND, "worker"),
                         observed_facts(self.project))
        self.path().unlink()
        self.path().symlink_to(self.path().parent / "missing-target.json")
        self.assertIsNone(emit_missing_finish_event(self.project, "worker", "r"))
        self.assertNotIn((MISSING_FINISH_EVENT_KIND, "worker"),
                         observed_facts(self.project))
