"""Queue communication: the operator/host CLI, opening facts, readiness and imported work."""
import contextlib
import dataclasses
import datetime as dt
import io
import json
import os
import subprocess
import sys
import unittest
from unittest.mock import patch

import support  # noqa: F401
from support import (Fixture, ROOT, ScriptDriver, corrupt_history_record,
                     history_message_path, history_ordinals, history_record)
from mizu import cli, dispatch_evidence, queue_facts, unit_finish
from mizu.errors import Denied, ProtocolError
from mizu.kernel import parse_queues
from mizu.project import Project
from mizu.role_admission import should_run
from mizu.runtime import Engine
from mizu_development.creation import make_seed

QUEUES = {
    "notes": {
        "write": ["role:*", "operator", "host"],
        "read": ["role:worker", "operator"],
        "wake": ["role:worker"],
        "schema": {"title": {"type": "string", "max": 80, "required": True},
                   "body": {"type": "string", "max": 1000}},
    },
    "answers": {"write": ["operator"], "read": ["role:*", "operator"]},
}


class QueueFixture(Fixture):
    def setUp(self):
        super().setUp()
        self.config = dataclasses.replace(self.config, queues=parse_queues(QUEUES))
        self.project = Project(self.config, self.project.name)

    def cli(self, *argv, stdin=None):
        out, err = io.StringIO(), io.StringIO()
        with patch.object(cli, "load", return_value=self.config), \
                contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            if stdin is not None:
                with patch("sys.stdin", io.StringIO(stdin)):
                    code = cli.main(["--config", str(self.file), *argv])
            else:
                code = cli.main(["--config", str(self.file), *argv])
        return code, (json.loads(out.getvalue()) if out.getvalue() else None), err.getvalue()


class QueueCliTests(QueueFixture):
    def test_operator_write_read_message_and_refs(self):
        code, first, _ = self.cli("queue", "sample", "write", "notes",
                                  "--body", json.dumps({"title": "Upstream release"}))
        self.assertEqual(code, 0)
        self.assertEqual((first["author"], first["seq"]), ("operator", 1))
        code, second, _ = self.cli("queue", "sample", "write", "notes", "--body", "-",
                                   "--ref", first["id"], stdin=json.dumps({"title": "Follow-up"}))
        self.assertEqual((code, second["refs"]), (0, [first["id"]]))
        # The operator's own writes are credited at append, so they have
        # already been delivered to it and no plain read returns them.
        _, own, _ = self.cli("queue", "sample", "read", "notes")
        self.assertEqual(own["messages"], [])
        _, observed, _ = self.cli("queue", "sample", "write", "notes", "--host",
                                  "--body", json.dumps({"title": "Observed"}))
        code, page, _ = self.cli("queue", "sample", "read", "notes")
        self.assertEqual([m["seq"] for m in page["messages"]], [3])
        self.assertEqual(page["head"], 3)
        # A read delivers the host's message to the operator and records cli.
        store = self.project.kernel_queues
        self.assertTrue(store.delivered("notes", 3, "operator"))
        fact = json.loads((self.project.root / "queues" / "notes" / "delivery"
                           / "00000000000000000003" / "operator.json").read_text())
        self.assertEqual(fact["unit"], "cli")
        # An explicit cursor pages the whole history; a plain read is drained.
        _, history, _ = self.cli("queue", "sample", "read", "notes", "--cursor", "0")
        self.assertEqual([m["seq"] for m in history["messages"]], [1, 2, 3])
        _, tail, _ = self.cli("queue", "sample", "read", "notes", "--cursor", "1")
        self.assertEqual([m["seq"] for m in tail["messages"]], [2, 3])
        _, empty, _ = self.cli("queue", "sample", "read", "notes")
        self.assertEqual(empty["messages"], [])
        _, message, _ = self.cli("queue", "sample", "message", second["id"])
        self.assertEqual(message["body"], {"title": "Follow-up"})
        _, incoming, _ = self.cli("queue", "sample", "refs", first["id"], "--direction", "in")
        self.assertEqual([m["id"] for m in incoming["messages"]], [second["id"]])
        _, outgoing, _ = self.cli("queue", "sample", "refs", second["id"], "--direction", "out")
        self.assertEqual([m["id"] for m in outgoing["messages"]], [first["id"]])

    def test_host_principal_and_grants_fail_closed_as_json(self):
        code, written, _ = self.cli("queue", "sample", "write", "notes", "--host",
                                    "--body", json.dumps({"title": "Observed"}))
        self.assertEqual((code, written["author"]), (0, "host"))
        code, out, err = self.cli("queue", "sample", "write", "answers", "--host",
                                  "--body", json.dumps({"body": "x"}))
        self.assertNotEqual(code, 0)
        self.assertIsNone(out)
        self.assertEqual(json.loads(err)["type"], "Denied")
        code, _, err = self.cli("queue", "sample", "write", "notes", "--body", "[1]")
        self.assertNotEqual(code, 0)
        self.assertIn("error", json.loads(err))

    def test_idempotent_id_and_delayed_delivery(self):
        body = json.dumps({"title": "Retry"})
        ident = "a" * 32
        _, first, _ = self.cli("queue", "sample", "write", "notes", "--body", body,
                               "--id", ident, "--host")
        _, again, _ = self.cli("queue", "sample", "write", "notes", "--body", body,
                               "--id", ident, "--host")
        self.assertEqual(first, again)
        _, later, _ = self.cli("queue", "sample", "write", "notes", "--body", json.dumps({"title": "Later"}),
                               "--deliver-at", "2099-01-01T00:00:00+00:00")
        self.assertEqual(later["deliver_at"], "2099-01-01T00:00:00+00:00")
        _, page, _ = self.cli("queue", "sample", "read", "notes")
        self.assertEqual([m["id"] for m in page["messages"]], [ident])
        self.assertTrue(page["delayed"])
        _, history, _ = self.cli("queue", "sample", "read", "notes", "--cursor", "0")
        self.assertEqual([m["id"] for m in history["messages"]], [ident])


class QueueFactsTests(QueueFixture):
    def write(self, title, actor="operator", **options):
        return self.project.kernel_queues.append("notes", {"title": title}, actor, **options)

    def test_pending_counts_due_run_and_newest(self):
        store = self.project.kernel_queues
        for index in range(5):
            self.write(f"m{index}")
        facts = store.pending("notes", "role:worker", newest=2)
        self.assertEqual((facts["count"], facts["more"]), (5, True))
        self.assertEqual([m["body"]["title"] for m in facts["messages"]], ["m0", "m1"])
        self.assertTrue(store.due("notes", "role:worker"))
        for seq in range(1, 6):
            store.record_delivery("notes", seq, "role:worker", "test")
        self.assertFalse(store.due("notes", "role:worker"))
        self.write("held", deliver_at="2099-01-01T00:00:00+00:00")
        self.write("after")
        self.assertEqual(store.pending("notes", "role:worker")["count"], 0)
        self.assertFalse(store.due("notes", "role:worker"))
        with self.assertRaises(Denied):
            store.pending("notes", "role:searcher")
        with self.assertRaises(Denied):
            store.pending("notes", "role:worker", newest=513)

    def test_opening_states_facts_for_readable_queues_only(self):
        self.write("first")
        self.write("second")
        self.project.kernel_queues.append("answers", {"body": "yes"}, "operator")
        rows = queue_facts.opening(self.project, "worker")
        self.assertEqual([row["queue"] for row in rows], ["notes", "answers"])
        notes = rows[0]
        self.assertEqual(notes["count"], 2)
        self.assertEqual(len(notes["messages"]), self.config.limits.queue_opening_messages - 1)
        self.assertEqual(queue_facts.readable(self.config, "searcher"), ["answers"])
        self.assertEqual(queue_facts.waking(self.config, "worker"), ["notes"])
        self.assertEqual(queue_facts.waking(self.config, "searcher"), [])

    def test_opening_is_bounded_by_configured_limit(self):
        for index in range(6):
            self.write(f"m{index}")
        limits = dataclasses.replace(self.config.limits, queue_opening_messages=1)
        self.project.config = dataclasses.replace(self.config, limits=limits)
        rows = queue_facts.opening(self.project, "worker")
        self.assertEqual((rows[0]["count"], [m["body"]["title"] for m in rows[0]["messages"]]),
                         (6, ["m0"]))

    def test_successive_openings_deliver_every_message_in_seq_order(self):
        for index in range(3):
            self.write(f"m{index}")
        limits = dataclasses.replace(self.config.limits, queue_opening_messages=1)
        roles = dict(self.config.roles)
        roles["worker"] = dataclasses.replace(
            roles["worker"], capabilities=(*roles["worker"].capabilities, "queues"))
        config = dataclasses.replace(self.config, roles=roles, limits=limits)
        self.project = Project(config, self.project.name)

        seen = []

        def observer(ctx, prompt, profile=None):
            shown = json.loads(prompt).get("queues", [])
            if shown:
                seen.append(shown[0]["messages"][0]["body"]["title"])
            ctx.handle("finish", {"outcome": "wait", "next_step": "Continue the work", "summary": "Seen", "state": "Next."})

        for _ in range(3):
            Engine(config, driver=ScriptDriver(observer)).run(self.project, "worker")
        self.assertEqual(seen, ["m0", "m1", "m2"])
        # No reader call: the openings themselves delivered every message in
        # seq order, so each is delivered and the wake has ended.
        store = self.project.kernel_queues
        for seq in (1, 2, 3):
            self.assertTrue(store.delivered("notes", seq, "role:worker"))
        self.assertFalse(queue_facts.due(self.project, "worker"))
        self.assertEqual(queue_facts.opening(self.project, "worker"), [])

    def test_pre_handoff_failure_keeps_the_only_wake(self):
        """Delivery is credited at the driver handoff, not at prompt setup."""
        roles = dict(self.config.roles)
        roles["worker"] = dataclasses.replace(
            roles["worker"], capabilities=(*roles["worker"].capabilities, "queues"))
        config = dataclasses.replace(self.config, roles=roles)
        self.project = Project(config, self.project.name)
        self.write("unseen")
        driver = ScriptDriver(lambda ctx, prompt, profile=None: ctx.handle(
            "finish", {"outcome": "wait", "next_step": "Continue the work", "summary": "Seen", "state": "Next."}))

        def fail_setup(*args, **kwargs):
            raise OSError("synthetic pre-handoff setup failure")

        with patch.object(dispatch_evidence, "capture_projection", side_effect=fail_setup):
            with self.assertRaises(OSError):
                Engine(config, driver=driver).run(self.project, "worker")
        # No prompt reached the driver, so nothing was delivered: the wake and
        # the pending message survive for a later unit.
        self.assertEqual(driver.calls, [])
        self.assertTrue(queue_facts.due(self.project, "worker"))
        self.assertFalse(self.project.kernel_queues.delivered("notes", 1, "role:worker"))
        self.assertEqual(len(queue_facts.opening(self.project, "worker")[0]["messages"]), 1)

        # A subsequent unit that does reach the driver hands over and credits it.
        Engine(config, driver=driver).run(self.project, "worker")
        self.assertFalse(queue_facts.due(self.project, "worker"))
        self.assertTrue(self.project.kernel_queues.delivered("notes", 1, "role:worker"))
        self.assertEqual(queue_facts.opening(self.project, "worker"), [])

    def test_referred_body_serialized_in_opening_is_credited(self):
        """A nested referred body handed to the driver is credited by its own queue/seq."""
        limits = dataclasses.replace(self.config.limits, queue_opening_messages=1)
        roles = dict(self.config.roles)
        roles["worker"] = dataclasses.replace(
            roles["worker"], capabilities=(*roles["worker"].capabilities, "queues"))
        config = dataclasses.replace(self.config, roles=roles, limits=limits)
        self.project = Project(config, self.project.name)
        store = self.project.kernel_queues
        store.append("answers", {"title": "filler"}, "operator")
        target = store.append("answers", {"title": "TARGET"}, "operator")
        store.append("notes", {"title": "reply"}, "operator", refs=[target["id"]])

        handed = []
        def reader(ctx, prompt, profile=None):
            for row in json.loads(prompt).get("queues", []):
                for message in row.get("messages", []):
                    for ref in message.get("refers", []):
                        handed.append(ref["body"]["title"])
            ctx.handle("finish", {"outcome": "wait", "next_step": "Continue the work", "summary": "Read", "state": "Next."})

        Engine(config, driver=ScriptDriver(reader)).run(self.project, "worker")
        # The target was beyond the one-message opening limit of its own queue,
        # but its body was serialized as a referred body and so was delivered.
        self.assertEqual(handed, ["TARGET"])
        self.assertTrue(store.delivered("answers", target["seq"], "role:worker"))
        # No reader call drains it: it will not be shown again.
        self.assertNotIn(target["seq"], [m["seq"] for m in
                         store.pending("answers", "role:worker")["messages"]])

    def test_shared_referred_body_is_serialized_once_per_opening(self):
        limits = dataclasses.replace(self.config.limits, queue_opening_messages=2)
        roles = dict(self.config.roles)
        roles["worker"] = dataclasses.replace(
            roles["worker"], capabilities=(*roles["worker"].capabilities, "queues"))
        config = dataclasses.replace(self.config, roles=roles, limits=limits)
        self.project = Project(config, self.project.name)
        store = self.project.kernel_queues
        store.append("answers", {"title": "filler-1"}, "operator")
        store.append("answers", {"title": "filler-2"}, "operator")
        target = store.append("answers", {"title": "TARGET"}, "operator")
        store.append("notes", {"title": "reply-1"}, "operator", refs=[target["id"]])
        store.append("notes", {"title": "reply-2"}, "operator", refs=[target["id"]])
        prompts = []

        def reader(ctx, prompt, profile=None):
            prompts.append(json.loads(prompt))
            ctx.handle("finish", {"outcome": "wait", "next_step": "Continue the work", "summary": "Read", "state": "Next."})

        Engine(config, driver=ScriptDriver(reader)).run(self.project, "worker")
        rows = prompts[0]["queues"]
        notes = next(row for row in rows if row["queue"] == "notes")["messages"]
        self.assertEqual([message["refs"] for message in notes], [[target["id"]], [target["id"]]])
        references = [ref for message in notes for ref in message.get("refers", [])]
        self.assertEqual([ref["id"] for ref in references], [target["id"], target["id"]])
        bodies = [ref for ref in references if "body" in ref]
        self.assertEqual(len(bodies), 1)
        self.assertEqual(bodies[0]["body"]["title"], "TARGET")
        self.assertEqual(references[1]["body_omitted"], "already_in_opening")
        self.assertTrue(store.delivered("answers", target["seq"], "role:worker"))

    def test_previously_delivered_referred_body_is_not_repeated(self):
        limits = dataclasses.replace(self.config.limits, queue_opening_messages=2)
        roles = dict(self.config.roles)
        roles["worker"] = dataclasses.replace(
            roles["worker"], capabilities=(*roles["worker"].capabilities, "queues"))
        config = dataclasses.replace(self.config, roles=roles, limits=limits)
        self.project = Project(config, self.project.name)
        store = self.project.kernel_queues
        target = store.append("answers", {"title": "TARGET"}, "operator")
        store.record_delivery("answers", target["seq"], "role:worker", "prior-unit")
        store.append("notes", {"title": "reply-1"}, "operator", refs=[target["id"]])
        store.append("notes", {"title": "reply-2"}, "operator", refs=[target["id"]])
        prompts = []

        def reader(ctx, prompt, profile=None):
            prompts.append(json.loads(prompt))
            ctx.handle("finish", {"outcome": "wait", "next_step": "Continue the work", "summary": "Read", "state": "Next."})

        Engine(config, driver=ScriptDriver(reader)).run(self.project, "worker")
        notes = next(row for row in prompts[0]["queues"] if row["queue"] == "notes")["messages"]
        references = [ref for message in notes for ref in message.get("refers", [])]
        self.assertEqual(len(references), 2)
        self.assertTrue(all(ref == {"id": target["id"],
                                   "body_omitted": "previously_delivered"}
                            for ref in references))
        self.assertTrue(all(message["refs"] == [target["id"]] for message in notes))
        self.assertTrue(store.delivered("answers", target["seq"], "role:worker"))
        self.assertEqual(store.message(target["id"], "role:worker")["body"],
                         {"title": "TARGET"})

    def test_over_budget_referred_body_is_omitted_without_delivery_and_allows_exact_read(self):
        limits = dataclasses.replace(self.config.limits, queue_opening_messages=1,
                                     queue_opening_ref_bytes=18)
        roles = dict(self.config.roles)
        roles["worker"] = dataclasses.replace(
            roles["worker"], capabilities=(*roles["worker"].capabilities, "queues"))
        config = dataclasses.replace(self.config, roles=roles, limits=limits)
        self.project = Project(config, self.project.name)
        store = self.project.kernel_queues
        store.append("answers", {"title": "filler"}, "operator")
        target = store.append("answers", {"title": "TARGET"}, "operator")
        reply = store.append("notes", {"title": "reply"}, "operator", refs=[target["id"]])
        prompts = []

        def reader(ctx, prompt, profile=None):
            prompts.append(json.loads(prompt))
            ctx.handle("finish", {"outcome": "wait", "next_step": "Continue the work", "summary": "Read", "state": "Next."})

        Engine(config, driver=ScriptDriver(reader)).run(self.project, "worker")
        note = next(row for row in prompts[0]["queues"] if row["queue"] == "notes")["messages"][0]
        self.assertEqual(note["body"], {"title": "reply"})
        self.assertEqual(note["refers"], [{"id": target["id"], "body_omitted": "budget"}])
        # The pending message itself is handed over and credited; the omitted
        # context keeps its exact id and is not credited until it is read.
        self.assertTrue(store.delivered("notes", reply["seq"], "role:worker"))
        self.assertFalse(store.delivered("answers", target["seq"], "role:worker"))
        self.assertEqual(store.message(target["id"], "role:worker", unit="exact-read")["body"],
                         {"title": "TARGET"})
        self.assertTrue(store.delivered("answers", target["seq"], "role:worker"))

    def test_ref_to_selected_pending_message_reuses_the_row_body(self):
        limits = dataclasses.replace(self.config.limits, queue_opening_messages=2)
        roles = dict(self.config.roles)
        roles["worker"] = dataclasses.replace(
            roles["worker"], capabilities=(*roles["worker"].capabilities, "queues"))
        config = dataclasses.replace(self.config, roles=roles, limits=limits)
        self.project = Project(config, self.project.name)
        store = self.project.kernel_queues
        original = store.append("notes", {"title": "original"}, "operator")
        reply = store.append("notes", {"title": "reply"}, "operator", refs=[original["id"]])
        prompts = []

        def reader(ctx, prompt, profile=None):
            prompts.append(json.loads(prompt))
            ctx.handle("finish", {"outcome": "wait", "next_step": "Continue the work", "summary": "Read", "state": "Next."})

        Engine(config, driver=ScriptDriver(reader)).run(self.project, "worker")
        notes = next(row for row in prompts[0]["queues"] if row["queue"] == "notes")["messages"]
        self.assertEqual([message["body"]["title"] for message in notes], ["original", "reply"])
        self.assertEqual(notes[1]["refers"],
                         [{"id": original["id"], "body_omitted": "already_in_opening"}])
        self.assertEqual(notes[0]["body"]["title"], "original")
        self.assertTrue(store.delivered("notes", original["seq"], "role:worker"))
        self.assertTrue(store.delivered("notes", reply["seq"], "role:worker"))

    def test_zero_ref_budget_leaves_refs_unexpanded_and_uncredited(self):
        limits = dataclasses.replace(self.config.limits, queue_opening_messages=1,
                                     queue_opening_ref_bytes=0)
        roles = dict(self.config.roles)
        roles["worker"] = dataclasses.replace(
            roles["worker"], capabilities=(*roles["worker"].capabilities, "queues"))
        config = dataclasses.replace(self.config, roles=roles, limits=limits)
        self.project = Project(config, self.project.name)
        store = self.project.kernel_queues
        store.append("answers", {"title": "filler"}, "operator")
        target = store.append("answers", {"title": "TARGET"}, "operator")
        store.append("notes", {"title": "reply"}, "operator", refs=[target["id"]])
        prompts = []

        def reader(ctx, prompt, profile=None):
            prompts.append(json.loads(prompt))
            ctx.handle("finish", {"outcome": "wait", "next_step": "Continue the work", "summary": "Read", "state": "Next."})

        Engine(config, driver=ScriptDriver(reader)).run(self.project, "worker")
        note = next(row for row in prompts[0]["queues"] if row["queue"] == "notes")["messages"][0]
        self.assertEqual(note["refs"], [target["id"]])
        self.assertTrue(note["refers_truncated"])
        self.assertNotIn("refers", note)
        self.assertFalse(store.delivered("answers", target["seq"], "role:worker"))
        self.assertEqual(store.message(target["id"], "role:worker", unit="exact-read")["body"],
                         {"title": "TARGET"})

    def test_truncation_keeps_stub_for_ref_already_in_opening(self):
        limits = dataclasses.replace(self.config.limits, queue_opening_messages=2,
                                     queue_opening_ref_bytes=0)
        roles = dict(self.config.roles)
        roles["worker"] = dataclasses.replace(
            roles["worker"], capabilities=(*roles["worker"].capabilities, "queues"))
        config = dataclasses.replace(self.config, roles=roles, limits=limits)
        self.project = Project(config, self.project.name)
        store = self.project.kernel_queues
        store.append("answers", {"title": "filler-1"}, "operator")
        store.append("answers", {"title": "filler-2"}, "operator")
        unseen = store.append("answers", {"title": "UNSEEN"}, "operator")
        original = store.append("notes", {"title": "original"}, "operator")
        reply = store.append("notes", {"title": "reply"}, "operator",
                             refs=[original["id"], unseen["id"]])
        prompts = []

        def reader(ctx, prompt, profile=None):
            prompts.append(json.loads(prompt))
            ctx.handle("finish", {"outcome": "wait", "next_step": "Continue the work", "summary": "Read", "state": "Next."})

        Engine(config, driver=ScriptDriver(reader)).run(self.project, "worker")
        notes = next(row for row in prompts[0]["queues"] if row["queue"] == "notes")["messages"]
        self.assertEqual([message["body"]["title"] for message in notes], ["original", "reply"])
        self.assertEqual(notes[1]["refs"], [original["id"], unseen["id"]])
        self.assertTrue(notes[1]["refers_truncated"])
        # The selected row is already serialized, so its exact id keeps the
        # stub; the unexamined sibling only remains named in refs.
        self.assertEqual(notes[1]["refers"],
                         [{"id": original["id"], "body_omitted": "already_in_opening"}])
        self.assertFalse(store.delivered("answers", unseen["seq"], "role:worker"))
        self.assertTrue(store.delivered("notes", original["seq"], "role:worker"))
        self.assertTrue(store.delivered("notes", reply["seq"], "role:worker"))
        self.assertEqual(store.message(unseen["id"], "role:worker", unit="exact-read")["body"],
                         {"title": "UNSEEN"})

    def test_exact_fit_referred_body_is_handed_over_before_truncation(self):
        body = {"n": "abcdef"}
        roles = dict(self.config.roles)
        roles["worker"] = dataclasses.replace(
            roles["worker"], capabilities=(*roles["worker"].capabilities, "queues"))
        config = dataclasses.replace(self.config, roles=roles)
        self.project = Project(config, self.project.name)
        store = self.project.kernel_queues
        store.append("answers", {"title": "filler-1"}, "operator")
        store.append("answers", {"title": "filler-2"}, "operator")
        first = store.append("answers", body, "operator")
        second_body = {**body, "n": "ghijkl"}
        second = store.append("answers", second_body, "operator")
        store.append("notes", {"title": "first"}, "operator",
                     refs=[first["id"], second["id"]])
        store.append("notes", {"title": "second"}, "operator", refs=[first["id"]])
        # The read budget counts immutable record bytes (body plus metadata),
        # so the exact-fit budget is the first record's file bytes, not just
        # its body JSON bytes. Measure it via the bounded lookup.
        budget = store.peek_ref(first["id"], "role:worker",
                                max_bytes=1024 * 1024)["record_bytes"]
        self.assertGreater(budget, len(json.dumps(body, ensure_ascii=True).encode("utf-8")))
        config = dataclasses.replace(
            config, limits=dataclasses.replace(
                config.limits, queue_opening_messages=2,
                queue_opening_ref_bytes=budget))
        self.project.config = config
        prompts = []

        def reader(ctx, prompt, profile=None):
            prompts.append(json.loads(prompt))
            ctx.handle("finish", {"outcome": "wait", "next_step": "Continue the work", "summary": "Read", "state": "Next."})

        Engine(config, driver=ScriptDriver(reader)).run(self.project, "worker")
        notes = next(row for row in prompts[0]["queues"] if row["queue"] == "notes")["messages"]
        self.assertEqual([message["body"]["title"] for message in notes], ["first", "second"])
        # The first body fits the budget exactly; the second unseen ref stops
        # expansion, but the body already paid for is handed over.
        self.assertEqual(notes[0]["refs"], [first["id"], second["id"]])
        self.assertTrue(notes[0]["refers_truncated"])
        self.assertEqual([ref["id"] for ref in notes[0]["refers"]], [first["id"]])
        self.assertEqual(notes[0]["refers"][0]["body"], body)
        # The later parent's stub is truthful: the body it names is in this
        # same opening, so it is neither truncated nor repeated.
        self.assertEqual(notes[1]["refers"],
                         [{"id": first["id"], "body_omitted": "already_in_opening"}])
        self.assertNotIn("refers_truncated", notes[1])
        embedded = [ref for message in notes for ref in message.get("refers", []) if "body" in ref]
        self.assertEqual(len(embedded), 1)
        self.assertEqual(sum(len(json.dumps(ref["body"]).encode("utf-8")) for ref in embedded),
                         len(json.dumps(body, ensure_ascii=True).encode("utf-8")))
        # The embedded body fits, and its record consumed the read budget exactly.
        self.assertLessEqual(
            sum(len(json.dumps(ref["body"]).encode("utf-8")) for ref in embedded), budget)
        self.assertEqual(store.peek_ref(
            first["id"], "role:worker", max_bytes=1024 * 1024)["record_bytes"], budget)
        self.assertTrue(store.delivered("answers", first["seq"], "role:worker"))
        self.assertFalse(store.delivered("answers", second["seq"], "role:worker"))
        self.assertEqual(store.message(second["id"], "role:worker", unit="exact-read")["body"],
                         second_body)

    def test_delayed_ref_charges_read_budget_and_stays_withheld(self):
        from mizu.fs import safe_read_info
        import mizu.kernel.queues as queue_kernel
        roles = dict(self.config.roles)
        roles["worker"] = dataclasses.replace(
            roles["worker"], capabilities=(*roles["worker"].capabilities, "queues"))
        config = dataclasses.replace(self.config, roles=roles)
        self.project = Project(config, self.project.name)
        store = self.project.kernel_queues
        deadline = (dt.datetime.now(dt.timezone.utc) + dt.timedelta(days=1)).isoformat()
        delayed = store.append("answers", {"title": "DELAYED"}, "operator",
                               deliver_at=deadline)
        small = store.append("answers", {"title": "s"}, "operator")
        store.append("notes", {"title": "parent"}, "operator",
                     refs=[delayed["id"], small["id"]])
        raw, _ = safe_read_info(
            store.root, f"queues/answers/messages/{delayed['seq']:020d}.json", 1024 * 1024)
        budget = len(raw)
        delayed_info = store.peek_ref(delayed["id"], "role:worker", max_bytes=budget)
        self.assertFalse(delayed_info["due"])
        self.assertFalse(delayed_info["size_refused"])
        self.assertIsNone(delayed_info["record"])
        self.assertEqual(delayed_info["record_bytes"], budget)
        real_safe_read_info = queue_kernel.safe_read_info
        read_limits = []
        read_lengths = []

        def measured_read(root, name, maximum, *args, **kwargs):
            read_limits.append(maximum)
            data, info = real_safe_read_info(root, name, maximum, *args, **kwargs)
            if "/messages/" in name:
                read_lengths.append(len(data))
            return data, info

        config = dataclasses.replace(
            config, limits=dataclasses.replace(
                config.limits, queue_opening_messages=1,
                queue_opening_ref_bytes=budget))
        self.project.config = config
        with patch.object(queue_kernel, "safe_read_info", side_effect=measured_read):
            rows = queue_facts.opening(self.project, "worker")
        note = next(row for row in rows if row["queue"] == "notes")["messages"][0]
        self.assertEqual(note["refs"], [delayed["id"], small["id"]])
        # The delayed record consumed the bounded read allowance; its body is
        # withheld and the later sibling remains named but unexamined.
        self.assertTrue(note.get("refers_truncated"))
        self.assertNotIn("refers", note)
        self.assertEqual(read_lengths, [budget])
        self.assertEqual(sum(read_lengths), budget)
        self.assertTrue(all(maximum <= budget for maximum in read_limits))
        queue_facts.deliver_opening(self.project, "worker", rows, "unit")
        self.assertTrue(store.delivered("notes", note["seq"], "role:worker"))
        self.assertFalse(store.delivered("answers", delayed["seq"], "role:worker"))
        self.assertFalse(store.delivered("answers", small["seq"], "role:worker"))
        self.assertEqual(store.message(small["id"], "role:worker", unit="exact-read")["body"],
                         {"title": "s"})

    def test_due_oversized_ref_is_stubbed_without_full_record_read(self):
        from mizu.fs import safe_read_info
        import mizu.kernel.queues as queue_kernel
        roles = dict(self.config.roles)
        roles["worker"] = dataclasses.replace(
            roles["worker"], capabilities=(*roles["worker"].capabilities, "queues"))
        config = dataclasses.replace(self.config, roles=roles)
        self.project = Project(config, self.project.name)
        store = self.project.kernel_queues
        store.append("answers", {"title": "filler-1"}, "operator")
        store.append("answers", {"title": "filler-2"}, "operator")
        big = store.append("answers", {"x": "a" * 200}, "operator")
        small = store.append("answers", {"x": "b"}, "operator")
        big_raw, _ = safe_read_info(
            store.root, f"queues/answers/messages/{big['seq']:020d}.json", 1024 * 1024)
        small_raw, _ = safe_read_info(
            store.root, f"queues/answers/messages/{small['seq']:020d}.json", 1024 * 1024)
        big_bytes, small_bytes = len(big_raw), len(small_raw)
        budget = big_bytes - 1
        self.assertGreater(big_bytes, budget)
        self.assertLessEqual(small_bytes, budget)
        refused = store.peek_ref(big["id"], "role:worker", max_bytes=budget)
        self.assertTrue(refused["size_refused"])
        self.assertIsNone(refused["due"])
        self.assertEqual(refused["record_bytes"], 0)
        self.assertIsNone(refused["record"])
        store.append("notes", {"title": "parent"}, "operator",
                     refs=[big["id"], small["id"]])
        config = dataclasses.replace(
            config, limits=dataclasses.replace(
                config.limits, queue_opening_messages=1,
                queue_opening_ref_bytes=budget))
        self.project.config = config
        read_limits = []
        read_lengths = []
        real_safe_read_info = queue_kernel.safe_read_info

        def measured_read(root, name, maximum, *args, **kwargs):
            read_limits.append(maximum)
            data, info = real_safe_read_info(root, name, maximum, *args, **kwargs)
            if "/messages/" in name:
                read_lengths.append(len(data))
            return data, info

        with patch.object(queue_kernel, "safe_read_info", side_effect=measured_read):
            rows = queue_facts.opening(self.project, "worker")
        note = next(row for row in rows if row["queue"] == "notes")["messages"][0]
        self.assertEqual(note["refers"][0], {"id": big["id"], "body_omitted": "budget"})
        self.assertEqual(note["refers"][1]["id"], small["id"])
        self.assertEqual(note["refers"][1]["body"], {"x": "b"})
        self.assertNotIn("refers_truncated", note)
        self.assertTrue(all(maximum <= budget for maximum in read_limits))
        self.assertEqual(read_lengths, [small_bytes])
        self.assertLessEqual(sum(read_lengths), budget)
        queue_facts.deliver_opening(self.project, "worker", rows, "unit")
        self.assertTrue(store.delivered("notes", note["seq"], "role:worker"))
        self.assertTrue(store.delivered("answers", small["seq"], "role:worker"))
        self.assertFalse(store.delivered("answers", big["seq"], "role:worker"))
        self.assertEqual(store.message(big["id"], "role:worker", unit="exact-read")["body"],
                         {"x": "a" * 200})

    def test_corrupt_ref_charges_read_budget_and_withholds_second_ref(self):
        """A post-read validation failure consumes its record bytes."""

        from mizu.fs import safe_read_info
        import mizu.kernel.queues as queue_kernel
        roles = dict(self.config.roles)
        roles["worker"] = dataclasses.replace(
            roles["worker"], capabilities=(*roles["worker"].capabilities, "queues"))
        config = dataclasses.replace(self.config, roles=roles)
        self.project = Project(config, self.project.name)
        store = self.project.kernel_queues
        bad = store.append("answers", {"title": "A" * 19}, "operator")
        good = store.append("answers", {"title": "s"}, "operator")
        bad_raw, _ = safe_read_info(
            store.root, f"queues/answers/messages/{bad['seq']:020d}.json", 1024 * 1024)
        good_raw, _ = safe_read_info(
            store.root, f"queues/answers/messages/{good['seq']:020d}.json", 1024 * 1024)
        self.assertEqual(len(bad_raw), 188)
        budget = 188
        self.assertLessEqual(len(good_raw), budget)
        store.append("notes", {"title": "parent"}, "operator",
                     refs=[bad["id"], good["id"]])
        # Corrupt the queue field after the id index is established,
        # keeping the file size identical so the bounded read still loads it.
        corrupted = bad_raw.replace(b'"queue":"answers"', b'"queue":"notesxx"')
        self.assertEqual(len(corrupted), budget)
        self.assertNotEqual(corrupted, bad_raw)
        (store.root / f"queues/answers/messages/{bad['seq']:020d}.json").write_bytes(corrupted)
        # The post-read mismatch reports an unavailable result that still
        # charges the loaded bytes, without exposing the malformed body.
        info = store.peek_ref(bad["id"], "role:worker", max_bytes=budget)
        self.assertIsNone(info["record"])
        self.assertFalse(info["size_refused"])
        self.assertIsNone(info["due"])
        self.assertEqual(info["record_bytes"], budget)
        config = dataclasses.replace(
            config, limits=dataclasses.replace(
                config.limits, queue_opening_messages=1,
                queue_opening_ref_bytes=budget))
        self.project.config = config
        read_limits = []
        read_lengths = []
        real_safe_read_info = queue_kernel.safe_read_info

        def measured_read(root, name, maximum, *args, **kwargs):
            read_limits.append(maximum)
            data, info = real_safe_read_info(root, name, maximum, *args, **kwargs)
            if "/messages/" in name:
                read_lengths.append(len(data))
            return data, info

        with patch.object(queue_kernel, "safe_read_info", side_effect=measured_read):
            rows = queue_facts.opening(self.project, "worker")
        note = next(row for row in rows if row["queue"] == "notes")["messages"][0]
        # Exact parent refs stay visible even though neither body is embedded.
        self.assertEqual(note["refs"], [bad["id"], good["id"]])
        self.assertTrue(note.get("refers_truncated"))
        for ref in note.get("refers", []):
            self.assertNotIn("body", ref)
        # Only the corrupt record was loaded; the cumulative bytes never
        # exceed the single 188-byte read budget, so the second valid ref
        # stays truncated/unexamined instead of being read.
        self.assertEqual(read_lengths, [budget])
        self.assertLessEqual(sum(read_lengths), budget)
        self.assertTrue(all(maximum <= budget for maximum in read_limits))
        self.assertNotIn("A" * 19, json.dumps(rows))
        queue_facts.deliver_opening(self.project, "worker", rows, "unit")
        self.assertTrue(store.delivered("notes", note["seq"], "role:worker"))
        self.assertFalse(store.delivered("answers", bad["seq"], "role:worker"))
        self.assertFalse(store.delivered("answers", good["seq"], "role:worker"))
        self.assertEqual(store.message(good["id"], "role:worker", unit="exact-read")["body"],
                         {"title": "s"})

    def test_unknown_ref_read_size_stops_later_lookups(self):
        """An I/O error with unknown byte cost cannot reuse the allowance."""
        first, second = "1" * 32, "2" * 32
        calls = []

        class BrokenStore:
            def peek_ref(self, ref, actor, *, max_bytes):
                calls.append((ref, actor, max_bytes))
                raise OSError("read byte count is unavailable")

        message = {"queue": "notes", "seq": 1, "refs": [first, second]}
        state = {"embedded_remaining": 188, "read_remaining": 188, "shown": {}}
        projected = queue_facts._with_thread(
            BrokenStore(), message, "role:worker", state)

        self.assertEqual(calls, [(first, "role:worker", 188)])
        self.assertEqual(projected["refs"], [first, second])
        self.assertTrue(projected["refers_truncated"])
        self.assertEqual(state["read_remaining"], 0)
        self.assertEqual(state["shown"][first], "unavailable")
        self.assertNotIn(second, state["shown"])

    def test_future_dated_referred_body_is_withheld_until_due(self):
        """A future referred body stays out of openings and is credited once due."""
        limits = dataclasses.replace(self.config.limits, queue_opening_messages=1)
        roles = dict(self.config.roles)
        roles["worker"] = dataclasses.replace(
            roles["worker"], capabilities=(*roles["worker"].capabilities, "queues"))
        config = dataclasses.replace(self.config, roles=roles, limits=limits)
        self.project = Project(config, self.project.name)
        store = self.project.kernel_queues
        deadline = (dt.datetime.now(dt.timezone.utc) + dt.timedelta(days=1)).isoformat()
        target = store.append("answers", {"title": "DELAYED-TARGET"}, "operator",
                              deliver_at=deadline)
        reply = store.append("notes", {"title": "reply"}, "operator", refs=[target["id"]])

        handed = []

        def reader(ctx, prompt, profile=None):
            rows = json.loads(prompt).get("queues", [])
            handed.append([m["body"]["title"] for row in rows for m in row["messages"]]
                          + [r["body"]["title"] for row in rows for m in row["messages"]
                             for r in m.get("refers", [])])
            ctx.handle("finish", {"outcome": "wait", "next_step": "Continue the work", "summary": "Read", "state": "Next."})

        Engine(config, driver=ScriptDriver(reader)).run(self.project, "worker")
        # The reply is handed over, but its future-dated reference is withheld:
        # a delayed body is neither delivered nor shown before its deadline.
        self.assertEqual(handed, [["reply"]])
        self.assertTrue(store.delivered("notes", reply["seq"], "role:worker"))
        self.assertFalse(store.delivered("answers", target["seq"], "role:worker"))
        self.assertEqual(store.pending("answers", "role:worker")["count"], 0)
        self.assertEqual(store.pending("answers", "role:worker", now=deadline)["count"], 1)

        handed.clear()
        with patch("mizu.kernel.queues.clock", return_value=deadline):
            Engine(config, driver=ScriptDriver(reader)).run(self.project, "worker")
        # Once due it is handed over by its own queue and credited once; no
        # later opening shows it again.
        self.assertEqual(handed, [["DELAYED-TARGET"]])
        self.assertTrue(store.delivered("answers", target["seq"], "role:worker"))
        with patch("mizu.kernel.queues.clock", return_value=deadline):
            self.assertEqual(store.pending("answers", "role:worker")["count"], 0)

    def test_unreadable_ref_is_not_serialized_nor_credited(self):
        """A body the reader never received stays undelivered."""
        roles = dict(self.config.roles)
        roles["worker"] = dataclasses.replace(
            roles["worker"], capabilities=(*roles["worker"].capabilities, "queues"))
        queues = dict(QUEUES)
        queues["secret"] = {"write": ["operator"], "read": ["operator"],
                            "schema": {"title": {"type": "string", "max": 80, "required": True}}}
        config = dataclasses.replace(self.config, roles=roles, queues=parse_queues(queues))
        self.project = Project(config, self.project.name)
        store = self.project.kernel_queues
        hidden = store.append("secret", {"title": "HIDDEN"}, "operator")
        store.append("notes", {"title": "reply"}, "operator", refs=[hidden["id"]])

        handed = []
        def reader(ctx, prompt, profile=None):
            for row in json.loads(prompt).get("queues", []):
                for message in row.get("messages", []):
                    handed.extend(message.get("refers", []))
            ctx.handle("finish", {"outcome": "wait", "next_step": "Continue the work", "summary": "Read", "state": "Next."})

        with patch.object(store, "record_delivery", wraps=store.record_delivery) as recorded:
            Engine(config, driver=ScriptDriver(reader)).run(self.project, "worker")
        self.assertEqual(handed, [])
        self.assertFalse(any(call.args[:3] ==
                             ("secret", hidden["seq"], "role:worker")
                             for call in recorded.call_args_list))

    def test_unit_opening_carries_queue_facts_without_instructions(self):
        self.write("Observed upstream release")
        prompts = []

        def driver(ctx, prompt, profile=None):
            prompts.append(json.loads(prompt))
            ctx.handle("finish", {"outcome": "wait", "next_step": "Continue the work", "summary": "Read the queue", "state": "Next."})

        roles = dict(self.config.roles)
        roles["worker"] = dataclasses.replace(roles["worker"],
                                              capabilities=(*roles["worker"].capabilities, "queues"))
        config = dataclasses.replace(self.config, roles=roles)
        self.project = Project(config, self.project.name)
        Engine(config, driver=ScriptDriver(driver)).run(self.project, "worker")
        queues = prompts[0]["queues"]
        self.assertEqual(queues[0]["queue"], "notes")
        self.assertEqual(queues[0]["count"], 1)
        self.assertEqual(queues[0]["messages"][0]["body"]["title"], "Observed upstream release")
        self.assertEqual(set(queues[0]), {"queue", "count", "more", "messages", "through"})

    def test_waking_message_keeps_no_finish_intent_when_interrupted(self):
        """An interrupted finish leaves no intent; opening delivery still consumes the wake."""
        roles = dict(self.config.roles)
        roles["worker"] = dataclasses.replace(
            roles["worker"], capabilities=(*roles["worker"].capabilities, "queues"))
        config = dataclasses.replace(self.config, roles=roles)
        self.project = Project(config, self.project.name)
        self.write("Observed upstream release")
        self.assertTrue(queue_facts.due(self.project, "worker"))

        first_prompts = []
        real_write = unit_finish.write_json

        def interrupt_at_finish(path, value, *args, **kwargs):
            if str(path).endswith("finish-intent.json"):
                raise ProtocolError("synthetic interruption")
            return real_write(path, value, *args, **kwargs)

        def interrupted(ctx, prompt, profile=None):
            first_prompts.append(json.loads(prompt))
            # Finish validation and close_exec have already run here; only
            # the durable finish intent remains. Interrupt exactly that write,
            # so the unit ends without a completed result.
            with patch("mizu.unit_finish.write_json", side_effect=interrupt_at_finish):
                ctx.handle("finish", {"outcome": "wait", "next_step": "Continue the work", "summary": "Interrupted",
                                      "state": "Next."})

        with self.assertRaisesRegex(ProtocolError, "synthetic interruption"):
            Engine(config, driver=ScriptDriver(interrupted)).run(self.project, "worker")

        # The first observer already saw the queue in its own opening facts.
        self.assertEqual(first_prompts[0]["queues"][0]["count"], 1)
        self.assertEqual(first_prompts[0]["queues"][0]["messages"][0]["body"]["title"],
                         "Observed upstream release")
        self.assertFalse(list((self.project.root / "runs").rglob("finish-intent.json")))
        # Delivery was recorded at dispatch, before the finish was interrupted:
        # the message is no longer due or in a later opening, and no wake loops.
        self.assertFalse(queue_facts.due(self.project, "worker"))
        self.assertEqual(queue_facts.opening(self.project, "worker"), [])
        self.assertTrue(self.project.kernel_queues.delivered("notes", 1, "role:worker"))

        prompts = []

        def observer(ctx, prompt, profile=None):
            prompts.append(json.loads(prompt))
            ctx.handle("finish", {"outcome": "wait", "next_step": "Continue the work", "summary": "Read queue", "state": "Next."})

        Engine(config, driver=ScriptDriver(observer)).run(self.project, "worker")
        self.assertEqual(prompts[0]["queues"], [])
        self.assertFalse(queue_facts.due(self.project, "worker"))
        self.assertEqual(queue_facts.opening(self.project, "worker"), [])

    def test_finished_unit_is_not_rewoken_by_messages_its_opening_delivered(self):
        roles = dict(self.config.roles)
        roles["worker"] = dataclasses.replace(
            roles["worker"], capabilities=(*roles["worker"].capabilities, "queues"))
        config = dataclasses.replace(self.config, roles=roles)
        self.project = Project(config, self.project.name)
        self.write("Observed upstream release")
        self.assertTrue(queue_facts.due(self.project, "worker"))
        prompts = []

        def reader(ctx, prompt, profile=None):
            prompts.append(json.loads(prompt))
            ctx.handle("finish", {"outcome": "wait", "next_step": "Continue the work", "summary": "Read, not acknowledged",
                                  "state": "Next."})

        Engine(config, driver=ScriptDriver(reader)).run(self.project, "worker")
        self.assertEqual(prompts[0]["queues"][0]["count"], 1)
        self.assertFalse(queue_facts.due(self.project, "worker"))
        # The opening's delivery drains it from both wakes and later openings.
        self.assertEqual(queue_facts.opening(self.project, "worker"), [])
        self.write("Another release")
        self.assertTrue(queue_facts.due(self.project, "worker"))

    def test_hidden_queues_section_credits_nothing_and_stays_pending(self):
        """A prompt without the queues section neither wakes nor credits queue content."""
        roles = dict(self.config.roles)
        roles["worker"] = dataclasses.replace(
            roles["worker"], capabilities=(*roles["worker"].capabilities, "queues"),
            context_exclude=("queues",))
        config = dataclasses.replace(self.config, roles=roles)
        self.project = Project(config, self.project.name)
        message = self.write("Observed upstream release")
        prompts = []

        def reader(ctx, prompt, profile=None):
            prompts.append(json.loads(prompt))
            ctx.handle("finish", {"outcome": "wait", "next_step": "Continue the work", "summary": "Read without the section",
                                  "state": "Next."})

        # Omitting the section also removes queue wake eligibility: an unshown
        # message must not wake every unit without ever being drained.
        self.assertNotIn("notes", queue_facts.waking(config, "worker"))
        self.assertFalse(queue_facts.due(self.project, "worker"))
        Engine(config, driver=ScriptDriver(reader)).run(self.project, "worker")
        self.assertNotIn("queues", prompts[0])
        # No false delivery fact: the content was never handed over.
        self.assertFalse(self.project.kernel_queues.delivered("notes", message["seq"], "role:worker"))
        # The message stays pending, so nothing is lost.
        rows = queue_facts.opening(self.project, "worker")
        self.assertEqual([m["seq"] for m in rows[0]["messages"]], [message["seq"]])

    def test_restored_queues_section_delivers_pending_message(self):
        """Returning the section delivers the still-pending message on the next opening."""
        message = self.write("Observed upstream release")
        roles = dict(self.config.roles)
        roles["worker"] = dataclasses.replace(
            roles["worker"], capabilities=(*roles["worker"].capabilities, "queues"))
        config = dataclasses.replace(self.config, roles=roles)
        self.project = Project(config, self.project.name)
        seen = []

        def reader(ctx, prompt, profile=None):
            seen.append(json.loads(prompt).get("queues", []))
            ctx.handle("finish", {"outcome": "wait", "next_step": "Continue the work", "summary": "Seen", "state": "Next."})

        Engine(config, driver=ScriptDriver(reader)).run(self.project, "worker")
        self.assertEqual(seen[0][0]["messages"][0]["seq"], message["seq"])
        self.assertTrue(self.project.kernel_queues.delivered("notes", message["seq"], "role:worker"))
        self.assertFalse(queue_facts.due(self.project, "worker"))

    def test_answer_wakes_asker_and_preserves_exact_question_reference(self):
        roles = dict(self.config.roles)
        roles["worker"] = dataclasses.replace(
            roles["worker"], capabilities=(*roles["worker"].capabilities, "queues"))
        queues = dict(self.config.queues)
        queues["answers"] = dataclasses.replace(queues["answers"], write=("role:*", "operator"), wake=())
        config = dataclasses.replace(self.config, roles=roles, queues=queues)
        self.project = Project(config, self.project.name)
        store = self.project.kernel_queues
        asked = store.append("answers", {"body": "May I?"}, "role:worker")
        self.assertFalse(queue_facts.due(self.project, "worker"))
        store.append("answers", {"body": "Yes"}, "operator", refs=[asked["id"]])
        self.assertTrue(queue_facts.due(self.project, "worker"))
        rows = queue_facts.opening(self.project, "worker")
        answer = next(m for m in rows[0]["messages"] if m["author"] == "operator")
        self.assertEqual(answer["refs"], [asked["id"]])
        self.assertEqual(answer["refers"], [{"id": asked["id"],
                                             "body_omitted": "previously_delivered"}])
        self.assertEqual(store.message(asked["id"], "role:worker")["body"]["body"], "May I?")

    def test_higher_priority_queue_admission_receives_pending_writer_handoff(self):
        roles = dict(self.config.roles)
        roles["worker"] = dataclasses.replace(
            roles["worker"], capabilities=(*roles["worker"].capabilities, "queues"))
        self.config = dataclasses.replace(self.config, roles=roles)
        self.project = Project(self.config, self.project.name)
        step = "Add the regression test."

        def handoff(ctx, *_):
            (ctx.workspace / "app.py").write_text("VALUE = 1\n", encoding="utf-8")
            ctx.handle("finish", {"outcome": "continue", "summary": "Prepared parser",
                                  "state": "The next unit should add the test.",
                                  "next_step": step})

        first = Engine(self.config, driver=ScriptDriver(handoff)).run(self.project, "worker")
        self.assertEqual(first["finish"]["next_step"], step)
        message = self.write("Observed upstream release")
        self.assertTrue(queue_facts.due(self.project, "worker"))
        prompts = []

        def handle_event(ctx, prompt, _=None):
            decoded = json.loads(prompt)
            prompts.append(decoded)
            ctx.handle("finish", {"outcome": "continue", "summary": "Handled event and renewed handoff",
                                  "state": "The handoff is still pending.", "next_step": step})

        Engine(self.config, driver=ScriptDriver(handle_event)).run(
            self.project, "worker", event_trigger=True)
        self.assertEqual(len(prompts), 1)
        self.assertEqual(prompts[0]["admission"], "queue")
        self.assertEqual(prompts[0]["continuation_step"], step)
        self.assertEqual(prompts[0]["queues"][0]["messages"][0]["id"], message["id"])
        # The event unit explicitly renews unfinished work through the existing
        # typed finish handoff.
        self.assertEqual(self.project.snapshots.get()["next_step"], step)
        later_prompts = []

        def complete(ctx, prompt, _=None):
            later_prompts.append(json.loads(prompt))
            ctx.handle("finish", {"outcome": "wait", "wait_seconds": 60, "summary": "Completed the handoff",
                                  "state": "The requested test is complete."})

        Engine(self.config, driver=ScriptDriver(complete)).run(self.project, "worker")
        self.assertEqual(later_prompts[0]["continuation_step"], step)
        snapshot = self.project.snapshots.get()
        self.assertNotIn("next_step", snapshot)
        self.assertIsNone(unit_finish._writer_next_task(self.project, snapshot, "worker"))

    def test_readiness_admits_on_due_message_in_a_waking_queue(self):
        snapshot = self.project.snapshots.get()
        self.project.set_control(armed=True, paused=False)
        self.assertFalse(queue_facts.due(self.project, "worker"))
        self.write("Wake")
        self.assertTrue(queue_facts.due(self.project, "worker"))
        self.assertTrue((self.project.root / "wake" / "worker").exists())
        with patch("mizu.project.Project.consumer_wake", side_effect=AssertionError("writer scan")):
            self.assertTrue(should_run(self.project, snapshot, role_name="worker"))
        self.project.kernel_queues.record_delivery("notes", 1, "role:worker", "test")
        self.assertFalse(queue_facts.due(self.project, "worker"))
        # A message in a queue that does not wake the role is no reason to admit it.
        self.project.kernel_queues.append("answers", {"body": "later"}, "operator")
        self.assertFalse(queue_facts.due(self.project, "worker"))


class ImportedWorkTests(Fixture):
    def test_operator_open_command_runs_as_process_and_records_one_cas(self):
        store = self.project.work_items
        item = store.create(idempotency_key="operator-open-process", title="Blocked for operator",
                            actor="worker")["record"]["work_item"]
        store.transition(item["id"], expected_rev=1, status="doing", actor="worker")
        store.transition(item["id"], expected_rev=2, status="blocked", actor="worker",
                         wait={"kind": "code_change"})
        env = dict(os.environ)
        env["PYTHONPATH"] = (str(ROOT / "src") + os.pathsep + str(ROOT / "tests")
                             + os.pathsep + env.get("PYTHONPATH", ""))
        result = subprocess.run(
            [sys.executable, "-m", "mizu", "--config", str(self.file), "work-items", "open",
             self.project.name, item["id"], "--expected-rev", "3", "--reason", "Operator reroute"],
            cwd=ROOT, capture_output=True, text=True, encoding="utf-8", env=env,
            check=False, timeout=20)
        self.assertEqual(result.returncode, 0, result.stderr)
        opened = json.loads(result.stdout)
        current = store.current(item["id"])
        self.assertEqual((opened["status"], opened["rev"], opened["actor"], opened["reason"]),
                         ("open", 4, "operator", "Operator reroute"))
        self.assertIsNone(opened.get("wait"))
        self.assertEqual((current["status"], current["rev"], current.get("wait")),
                         ("open", 4, None))
        self.assertTrue(store.audit()["consistent"])

    def test_imported_seed_with_legacy_origin_and_inert_wait_opens_by_operator(self):
        store = self.project.work_items
        created = store.create(idempotency_key="converted-work", title="Converted work",
                               actor="worker")["record"]["work_item"]
        item_id = created["id"]
        seed = make_seed(item_id, "Converted work", {"insight_id": "abc", "rev": 2},
                         "2026-01-01T00:00:00+00:00")
        seed.update(status="blocked", wait={"kind": "retired_kind", "target": "abc"})
        corrupt_history_record(self.project, item_id, 1,
                               record={"kind": "imported", "work_item": seed})
        self.assertEqual(history_ordinals(self.project, item_id), [1])
        self.assertTrue(history_message_path(self.project, item_id, 1).exists())
        item = store.current(item_id)
        self.assertEqual((item["status"], item["origin"]), ("blocked", {"insight_id": "abc", "rev": 2}))
        from mizu_development.waits import liveness
        self.assertEqual(liveness(store, item["wait"], None)["reason"], "unsupported_wait")
        args = cli.parser().parse_args(["--config", str(self.file), "work-items", "open", "sample",
                                        item_id, "--expected-rev", "1", "--reason", "Wait kind retired"])
        opened = cli._execute(self.config, args)
        self.assertEqual((opened["status"], opened["actor"], opened["holder"]), ("open", "operator", None))
        self.assertEqual(store.audit()["consistent"], True)

    def test_documented_imported_create_json_is_accepted_and_reopened(self):
        # This is the exact imported record documented in docs/operations.md for a
        # converted decision-seeded item whose wait kind was removed.
        store = self.project.work_items
        documented = store.create(idempotency_key="documented-import",
                                  title="Finish the retained work",
                                  actor="worker")["record"]["work_item"]
        item_id = documented["id"]
        document = {
            "kind": "imported",
            "work_item": {
                "id": item_id,
                "title": "Finish the retained work",
                "origin": {"insight_id": "7f3a91c2d4e6", "rev": 2},
                "status": "blocked",
                "wait": {"kind": "insight_decided", "target": "7f3a91c2d4e6"},
                "rev": 1,
                "holder": None,
                "created_at": "2026-01-01T00:00:00+00:00",
                "updated_at": "2026-01-01T00:00:00+00:00",
            },
        }
        corrupt_history_record(self.project, item_id, 1, record=document)
        self.assertEqual(history_ordinals(self.project, item_id), [1])
        self.assertTrue(history_message_path(self.project, item_id, 1).exists())
        item = store.current(item_id)
        self.assertEqual(item["status"], "blocked")
        self.assertEqual(item["origin"], {"insight_id": "7f3a91c2d4e6", "rev": 2})
        from mizu_development.waits import liveness
        self.assertEqual(liveness(store, item["wait"], None)["reason"], "unsupported_wait")
        # The removed wait is inert; the operator conversion reopens the item.
        args = cli.parser().parse_args([
            "--config", str(self.file), "work-items", "open", "sample", item_id,
            "--expected-rev", "1", "--reason", "Wait kind retired by stage 2; reopened for triage",
        ])
        opened = cli._execute(self.config, args)
        self.assertEqual((opened["status"], opened["actor"], opened["holder"]),
                         ("open", "operator", None))
        self.assertIsNone(opened.get("wait"))
        self.assertEqual(store.audit()["consistent"], True)

        # The same runbook promises reopening object_resolved on an insight or
        # record. Those subjects were retired, so the stored wait must stay
        # bounded inert history that audits and reopens by operator CAS, while
        # live work-item object waits remain strictly validated.
        for subject_type in ("insight", "record"):
            created = store.create(idempotency_key=f"retired-{subject_type}",
                                   title="Retired object wait",
                                   actor="worker")["record"]["work_item"]
            item_id = created["id"]
            seed = make_seed(item_id, "Retired object wait", {"insight_id": "7f3a91c2d4e6", "rev": 2},
                             "2026-01-01T00:00:00+00:00")
            seed.update(status="blocked",
                        wait={"kind": "object_resolved", "subject": {"type": subject_type, "id": "legacy"}})
            corrupt_history_record(self.project, item_id, 1,
                                   record={"kind": "imported", "work_item": seed})
            self.assertEqual(history_ordinals(self.project, item_id), [1])
            store._ledger.rebuild("items")
            current = store.current(item_id)
            self.assertEqual(liveness(store, current["wait"], None)["reason"], "unsupported_wait")
            self.assertEqual(store.audit()["consistent"], True)
            args = cli.parser().parse_args([
                "--config", str(self.file), "work-items", "open", "sample", item_id,
                "--expected-rev", "1", "--reason", "Retired object subject; reopened for triage",
            ])
            reopened = cli._execute(self.config, args)
            self.assertEqual((reopened["status"], reopened.get("wait")), ("open", None))
            self.assertEqual(store.audit()["consistent"], True)

        # A later blocked revision carrying a retired object wait stays replayable
        # and reopenable, not reported as a corrupt chain.
        target = store.create(idempotency_key="target", title="Target", actor="worker")["record"]["work_item"]
        waiter = store.create(idempotency_key="waiter", title="Waiter", actor="worker")["record"]["work_item"]
        store.transition(waiter["id"], expected_rev=1, status="blocked", actor="worker",
                         wait={"kind": "object_resolved", "subject": {"type": "work_item", "id": target["id"]}})
        record = history_record(self.project, waiter["id"], 2)
        corrupt_history_record(
            self.project, waiter["id"], 2,
            record={**record, "wait": {"kind": "object_resolved",
                                       "subject": {"type": "record", "id": target["id"]}}})
        self.assertEqual(history_ordinals(self.project, waiter["id"]), [1, 2])
        store._ledger.rebuild("items")
        current = store.current(waiter["id"])
        self.assertEqual((current["rev"], current["status"]), (2, "blocked"))
        self.assertEqual(liveness(store, current["wait"], None)["reason"], "unsupported_wait")
        self.assertEqual(store.audit()["consistent"], True)
        args = cli.parser().parse_args([
            "--config", str(self.file), "work-items", "open", "sample", waiter["id"],
            "--expected-rev", "2", "--reason", "Retired object subject; reopened for triage",
        ])
        reopened = cli._execute(self.config, args)
        self.assertEqual((reopened["status"], reopened.get("wait")), ("open", None))
        self.assertEqual(store.audit()["consistent"], True)

    def test_new_origins_are_opaque_strings_and_closed_page_lists_them(self):
        store = self.project.work_items
        item = store.create(idempotency_key="k", title="From a message", actor="reviewer",
                            origin="f" * 32)["record"]["work_item"]
        self.assertEqual(item["origin"], "f" * 32)
        with self.assertRaises(Denied):
            store.create(idempotency_key="bad", title="Bad", actor="reviewer", origin={"insight_id": "x"})
        store.transition(item["id"], expected_rev=1, status="dropped", actor="worker", reason="Not needed")
        from mizu_development import notices
        self.assertEqual(notices.detail_payload(store, store.get(item["id"]))["creator"], "reviewer")
        closed = store.page_closed(origin="f" * 32)
        self.assertEqual([row["id"] for row in closed["items"]], [item["id"]])


if __name__ == "__main__":
    unittest.main()
