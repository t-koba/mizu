"""Queue acknowledgements bind only the bodies handed to this unit."""
import dataclasses
import json
from unittest.mock import patch

from support import Fixture, ScriptDriver
from test_work_notices import queues_for
from mizu import delivery_settlement as settlement, message_acks, storage_runs
from mizu.errors import ConfigError, Denied
from mizu.fs import canonical, digest
from mizu.kernel import parse_queues
from mizu.project import Project
from mizu.runtime import Engine
from mizu.storage import prune
from mizu.shared_records import ack_handle

ACTOR = "role:worker"
ACK_SCHEMA = {
    "source_queue": {"type": "string", "values": ["source"], "required": True},
    "source_id": {"type": "id", "required": True},
    "source_digest": {"type": "digest", "required": True},
    "source_refs_digest": {"type": "digest", "required": True},
    "ack_token": {"type": "digest", "required": True},
    "principal": {"type": "principal", "required": True},
}
QUEUES = {
    "source": {"write": ["host", ACTOR], "read": [ACTOR, "role:searcher", "host"],
               "ack_queue": "handled", "remove": ["host"], "retain_days": 0,
               "generic_write": True},
    "handled": {"write": ["host"], "read": ["host"], "remove": ["host"], "retain_days": 0,
                "schema": ACK_SCHEMA},
    "thread": {"write": ["host"], "read": [ACTOR, "host"]},
}
FINISH = {"outcome": "wait", "summary": "Handled a result", "state": "Next: check new results.", "wait_seconds": 1}


def token(message, role="worker"):
    return digest(canonical(["queue-message-ack-v1", role, message["queue"], message["id"],
                             digest(canonical(message["body"])), digest(canonical(message["refs"]))]))


class MessageAckTests(Fixture):
    def setUp(self):
        super().setUp()
        roles = {name: dataclasses.replace(role, capabilities=tuple(sorted(set(role.capabilities) | {"queues", "check_job"})))
                 for name, role in self.config.roles.items()}
        self.config = dataclasses.replace(self.config, roles=roles, queues=parse_queues(QUEUES),
            limits=dataclasses.replace(self.config.limits, tool_response_bytes=4096))
        self.project = Project(self.config, self.project.name)
        self.store = self.project.kernel_queues

    def seed(self, text="result", **options):
        return self.store.append("source", {"text": text}, "host", **options)

    def run_role(self, act):
        return Engine(self.config, driver=ScriptDriver(act)).run(self.project, "worker")

    def refuse(self, ctx, *tokens):
        with self.assertRaisesRegex(Denied, "unique event tokens delivered"):
            ctx.handle("finish", dict(FINISH, ack_events=list(tokens)))
        self.assertFalse((ctx.run_dir / "finish-intent.json").exists())

    def acks(self):
        # Host-authored acks credit the host on append, so an undelivered
        # read would skip them; page history explicitly. Delivery is not ack.
        return self.store.read("handled", "host", cursor=0)["messages"]

    def test_issued_handles_refuse_mixed_batch_then_settle_exact_tokens(self):
        sources = [self.seed(str(i)) for i in range(10)]

        def act(ctx, prompt, *_):
            rows = next(q["messages"] for q in json.loads(prompt)["queues"] if q["queue"] == "source")
            rows.extend(ctx.handle("message_read", {"id": src["id"]}) for src in sources[len(rows):])
            tokens = [row["ack_token"] for row in rows]
            handles = [row["ack_handle"] for row in rows]
            self.assertEqual(tokens, list(map(token, sources)))
            self.assertEqual(len(set(handles)), 10)
            for handle in handles:
                self.assertRegex(handle, r"^[0-9a-f]{16}$")
            other_role = dataclasses.replace(ctx.role, name="searcher")
            with patch.object(ctx, "role", other_role):
                foreign = ack_handle(ctx, tokens[0])
            stale = self.context().handle("message_read", {"id": sources[0]["id"]})["ack_handle"]
            bad = [handles[0], stale, foreign, tokens[0], tokens[1][:16], handles[2], handles[2], tokens[3][:4]]
            with self.assertRaises(Denied) as error:
                ctx.handle("finish", dict(FINISH, ack_events=bad))
            self.assertIn("unknown [1, 2, 4, 7]", str(error.exception))
            self.assertIn("duplicate [0, 3, 5, 6]", str(error.exception))
            self.assertIsNone(ctx.finished)
            self.assertFalse((ctx.run_dir / "finish-intent.json").exists())
            self.assertEqual(self.acks(), [])
            ctx.handle("finish", dict(FINISH, ack_events=handles))
            self.assertEqual(ctx.finished["ack_events"], tokens)

        self.assertEqual(self.run_role(act)["status"], "completed")
        self.assertCountEqual([row["body"]["ack_token"] for row in self.acks()], map(token, sources))

    def test_visible_sources_only_and_exact_binding(self):
        ctx = self.context()
        own = ctx.handle("queue_write", {"queue": "source", "body": {"text": "mine"}})
        src = self.seed(refs=[own["id"]])
        latent = self.seed(refs=[own["id"]], deliver_at="2099-01-01T00:00:00+00:00")
        queried = ctx.handle("queue_query", {"queue": "source", "query": {"select": ["message"]}})
        self.assertNotIn("ack_token", own)
        self.assertNotIn("ack_token", str(queried))
        for row in (src, own, latent):
            self.refuse(ctx, token(row))
        refs = ctx.handle("message_refs", {"id": own["id"], "direction": "to"})["messages"]
        self.assertEqual({r["id"]: r.get("ack_token") for r in refs},
                         {src["id"]: token(src), latent["id"]: None})
        self.refuse(ctx, token(own))  # lookup anchor was not returned
        self.refuse(ctx, token(latent))
        self.refuse(ctx, token(dict(src, refs=[])))
        self.refuse(ctx, token(dict(src, body={"text": "different"})))
        self.refuse(ctx, token(src, "searcher"))
        self.refuse(ctx, token(src), token(src))
        self.refuse(self.context(), token(src))  # another unit of the same role
        observer = self.context("searcher").handle("message_read", {"id": src["id"]})
        # Host-authored acks: any reader delivered the body is offered its own
        # role-bound token when the host can append/consume. The worker cannot
        # use the searcher token and vice versa.
        self.assertEqual(observer["ack_token"], token(src, "searcher"))
        history = ctx.handle("queue_read", {"queue": "source", "cursor": 0})["messages"]
        self.assertEqual([r["ack_token"] for r in history], [token(own), token(src)])
        self.assertEqual(ctx.handle("message_read", {"id": src["id"]})["ack_token"], token(src))
        self.assertEqual(self.acks(), [])

    def test_paged_result_only_credits_complete_rows(self):
        ctx = self.context()
        small = self.seed()
        large = self.seed('日\\"' * 3000)
        response = ctx.handle("queue_read", {"queue": "source"})
        self.assertTrue(response["truncated"])
        self.assertIn(token(small), response["page"])
        self.assertIn(token(large), response["page"])  # token precedes the body
        self.assertEqual(ctx.message_acks.delivered, {token(small)})
        self.refuse(ctx, token(large))
        while "continue" in response:
            args = {k: response["continue"][k] for k in ("offset", "cursor")}
            response = ctx.handle("result_read", args)
        self.assertEqual(ctx.message_acks.delivered, {token(small), token(large)})
        self.assertTrue(ctx.handle("finish", dict(FINISH, ack_events=[token(large)]))["sealed"])
        self.assertEqual(self.acks(), [])  # finish intent alone is not success

    def test_opening_omits_delivered_source_and_exact_read_settles_with_terminal_notice(self):
        self.config = dataclasses.replace(self.config, queues={**self.config.queues, **queues_for()})
        self.project = Project(self.config, self.project.name)
        self.store = self.project.kernel_queues
        refs = [self.seed(id=n * 32)["id"] for n in ("2", "1")]
        src = self.seed(refs=refs)
        for message_id in (*refs, src["id"]):
            self.store.message(message_id, ACTOR, unit="earlier-unit")
        self.store.append("thread", {}, "host", refs=[src["id"]])
        items = self.project.work_items
        seed = items.create(idempotency_key="review", title="Review", actor="worker")["record"]["work_item"]
        items.transition(seed["id"], expected_rev=1, status="dropped", actor="worker", reason="bye")
        [notice] = self.store.read("nq", "host", cursor=0)["messages"]

        def receipts():
            return self.acks() + self.store.read("nack", "host", cursor=0)["messages"]

        def act(ctx, prompt, *_):
            prompt = json.loads(prompt)
            rows = {row["queue"]: row["messages"] for row in prompt["queues"]}
            self.assertNotIn("source", rows)
            nested = rows["thread"][0]["refers"][0]
            self.assertEqual(nested, {"id": src["id"], "body_omitted": "previously_delivered",
                                      "handling": {"latest_reply": None, "work_item": None,
                                                   "work_items": 0}})
            unselected = self.seed("Not handled")
            self.assertEqual(ctx.handle("message_read", {"id": unselected["id"]})["ack_token"], token(unselected))
            read = ctx.handle("message_read", {"id": src["id"]})
            self.assertEqual(read["ack_token"], token(src))
            self.assertEqual(receipts(), [])
            [opened] = rows["nq"]
            self.assertEqual(opened["ack_token"], token(notice))
            ctx.handle("finish", dict(FINISH, ack_events=[read["ack_handle"], opened["ack_handle"]]))
            self.assertEqual(receipts(), [])

        result = self.run_role(act)
        self.assertEqual(result["status"], "completed")
        [ack] = self.acks()
        [receipt] = self.store.read("nack", "host", cursor=0)["messages"]
        self.assertEqual((ack["id"], ack["author"], ack["refs"]), (token(src)[:32], "host", [src["id"]]))
        self.assertEqual(ack["body"], {"source_id": src["id"], "source_queue": "source",
                                      "source_digest": digest(canonical(src["body"])),
                                      "source_refs_digest": digest(canonical(src["refs"])),
                                      "ack_token": token(src), "principal": ACTOR})
        self.assertEqual(self.store.message(src["id"], ACTOR), src)
        self.assertEqual(receipt["body"]["ack_token"], token(notice))

        def retry(ctx, prompt, *_):
            self.assertNotIn("nq", [q["queue"] for q in json.loads(prompt).get("queues", [])])
            read = ctx.handle("message_read", {"id": src["id"]})
            self.assertEqual(read["ack_token"], token(src))
            ctx.handle("finish", dict(FINISH, ack_events=[read["ack_token"]]))

        self.assertEqual(self.run_role(retry)["status"], "completed")
        self.assertEqual(receipts(), [ack, receipt])

    def test_unshown_opening_and_unavailable_source(self):
        src = self.seed()
        role = dataclasses.replace(self.config.roles["worker"], context_exclude=("queues",))
        self.config = dataclasses.replace(self.config, roles={**self.config.roles, "worker": role})
        self.project = Project(self.config, self.project.name)

        def act(ctx, prompt, *_):
            self.assertNotIn("queues", json.loads(prompt))
            self.refuse(ctx, token(src))
            self.assertFalse(self.store.delivered("source", src["seq"], ACTOR))
            read = ctx.handle("message_read", {"id": src["id"]})
            self.store.remove(src["id"], "host")  # superseded while the worker was handling it
            ctx.handle("finish", dict(FINISH, ack_events=[read["ack_token"]]))

        self.assertEqual(self.run_role(act)["status"], "completed")
        self.assertEqual(self.acks(), [])
        self.assertEqual(settlement.inventory(self.project.root, storage_runs.Scan(self.project.root), deployment=self.project.config.deployment),
                         (set(), [], []))

    def test_ack_retry_after_ambiguous_append_and_host_processing(self):
        # Without work history even a development queue name is just a queue.
        name = "work_wait_results"
        decls = {name: QUEUES["source"], "handled": dict(QUEUES["handled"], schema={
            **ACK_SCHEMA, "source_queue": dict(ACK_SCHEMA["source_queue"], values=[name])})}
        self.config = dataclasses.replace(self.config, queues=parse_queues(decls))
        self.project = Project(self.config, self.project.name)
        self.store = self.project.kernel_queues
        src = self.store.append(name, {"text": "ordinary"}, "host")
        emit = message_acks.Source.append

        def interrupted(source, *args):
            emit(source, *args)
            raise OSError("Interrupted after durable append")

        with patch.object(message_acks.Source, "append", interrupted):
            result = self.run_role(lambda ctx, *_: ctx.handle("finish", dict(FINISH, ack_events=[token(src)])))
        [ack] = self.acks()
        self.store.remove(src["id"], "host")
        self.store.remove(ack["id"], "host")
        self.assertEqual(settlement.inventory(self.project.root, storage_runs.Scan(self.project.root), deployment=self.project.config.deployment)[:2],
                         ({result["run"]}, [result["run"]]))
        prune(self.project, apply=True)
        self.assertEqual(settlement.inventory(self.project.root, storage_runs.Scan(self.project.root), deployment=self.project.config.deployment),
                         (set(), [], []))
        # Replay did not resurrect the processed ack: history shows only its
        # removal fact, never a live body again.
        self.assertEqual([row for row in self.acks() if "body" in row], [])

    def test_blocked_acknowledged_bounded_and_check_join_never_append(self):
        for mode in ("blocked", "bounded", "join"):
            with self.subTest(mode=mode):
                before = len(self.acks())
                src = self.seed(mode)

                def act(ctx, *_):
                    read = ctx.handle("message_read", {"id": src["id"]})
                    args = dict(FINISH, ack_events=[read["ack_token"]])
                    if mode in ("blocked", "join"):
                        args.pop("wait_seconds")
                    if mode == "blocked":
                        args["outcome"] = "blocked"
                    if mode == "join":
                        args["wait_for_check"] = ctx._op_verify({})["id"]
                    if mode == "bounded":
                        ctx.bound_hit = "tools"
                    ctx.handle("finish", args)

                result = self.run_role(act)
                self.assertEqual(result["finish"]["outcome"], "wait" if mode == "join" else mode)
                if mode == "blocked":
                    # A successfully handled blocked finish acknowledges its
                    # explicitly selected tokens like any other success.
                    acks = self.acks()
                    self.assertEqual(len(acks), before + 1)
                    ack = acks[-1]
                    self.assertEqual((ack["id"], ack["author"], ack["refs"]),
                                     (token(src)[:32], "host", [src["id"]]))
                    self.assertEqual(ack["body"], {
                        "source_id": src["id"], "source_queue": "source",
                        "source_digest": digest(canonical(src["body"])),
                        "source_refs_digest": digest(canonical(src["refs"])),
                        "ack_token": token(src), "principal": ACTOR})
                    self.assertEqual(settlement.inventory(
                        self.project.root, storage_runs.Scan(self.project.root), deployment=self.project.config.deployment), (set(), [], []))
                else:
                    self.assertEqual(self.acks()[before:], [])
                    self.assertEqual(settlement.inventory(
                        self.project.root, storage_runs.Scan(self.project.root), deployment=self.project.config.deployment), (set(), [], []))

    def test_failed_finish_never_appends_but_selection_is_durable(self):
        src = self.seed("failed-fixture")
        with patch.object(settlement, "finalized", side_effect=OSError("Finalization interrupted")):
            with self.assertRaisesRegex(OSError, "Finalization interrupted"):
                self.run_role(lambda ctx, *_: ctx.handle(
                    "finish", dict(FINISH, ack_events=[
                        ctx.handle("message_read", {"id": src["id"]})["ack_token"]])))
        # No acknowledgement is appended on a failed finish, but the
        # pre-effect selection boundary at begin is already durable.
        self.assertEqual(self.acks(), [])
        pins, settled, temporary = settlement.inventory(
            self.project.root, storage_runs.Scan(self.project.root), deployment=self.project.config.deployment)
        self.assertEqual(len(pins), 1)
        self.assertEqual(settled, [])
        run = next(iter(pins))
        row = settlement._read(self.project.root, run, deployment=self.project.config.deployment)
        self.assertFalse(row["finalized"])
        self.assertTrue(row["closed"])
        self.assertEqual(set(row["manifests"]), {"messages"})
        self.assertEqual(set(row["selected"]["messages"]), {token(src)})
        self.assertEqual(row["effects"]["messages"], {token(src): "unresolved"})

    def test_worker_cannot_forge_host_ack(self):
        src = self.seed()
        forged = {"source_queue": "source", "source_id": src["id"],
                  "source_digest": digest(canonical(src["body"])),
                  "ack_token": token(src), "principal": ACTOR}
        ctx = self.context()
        ctx.handle("message_read", {"id": src["id"]})
        # Role/operator direct writes to the host-write-only ack queue are denied.
        for actor in (ACTOR, "role:searcher", "operator"):
            with self.subTest(actor=actor):
                with self.assertRaises(Denied):
                    self.store.append("handled", forged, actor, refs=[src["id"]])
        with self.assertRaises(Denied):
            ctx.handle("queue_write", {"queue": "handled", "body": forged, "refs": [src["id"]]})
        self.assertEqual(self.acks(), [])
        # The host path verifies the exact token binding.
        source = message_acks.Source("source", src["id"], digest(canonical(src["body"])),
                                     digest(canonical(src["refs"])), "handled")
        with self.assertRaises(Denied):
            source.append(self.store, "worker", token(src, "searcher"))
        with self.assertRaises(Denied):
            source.append(self.store, "worker", "0" * 64)
        self.assertEqual(self.acks(), [])

    def test_pre_finalization_selection_and_exact_retry_refs(self):
        src = self.seed()
        seen = {}

        def act(ctx, prompt, *_):
            read = ctx.handle("message_read", {"id": src["id"]})
            seen["token"] = read["ack_token"]
            ctx.handle("finish", dict(FINISH, ack_events=[read["ack_token"]]))
            # The finish intent alone appends nothing.
            self.assertEqual(self.acks(), [])

        orig_begin = settlement.begin

        def begin_and_check(context, finished):
            orig_begin(context, finished)
            # Pre-effect selection is durable before finalization/closure.
            row = settlement._read(self.project.root, context.run_dir.name, deployment=self.project.config.deployment)
            self.assertFalse(row["finalized"])
            self.assertFalse(row["closed"])
            self.assertIn("messages", row["manifests"])
            self.assertEqual(set(row["selected"]["messages"]), {seen["token"]})
            self.assertEqual(row["effects"]["messages"], {seen["token"]: "unresolved"})

        with patch.object(settlement, "begin", side_effect=begin_and_check):
            result = self.run_role(act)
        self.assertEqual(result["status"], "completed")
        [ack] = self.acks()
        # Same deterministic id/body/refs; the retry path reuses the exact operation.
        self.assertEqual(ack["id"], seen["token"][:32])
        self.assertEqual(ack["author"], "host")
        self.assertEqual(ack["refs"], [src["id"]])
        self.assertEqual(ack["body"]["principal"], ACTOR)
        self.assertEqual(ack["body"]["ack_token"], seen["token"])
        # Exact retry by id returns the same message without a new row.
        same = self.store.append("handled", ack["body"], "host", id=ack["id"], refs=[src["id"]])
        self.assertEqual(same["id"], ack["id"])
        self.assertEqual(len(self.acks()), 1)

    def test_settlement_rejects_message_bindings_before_selection(self):
        source = message_acks.Source(
            "source", "a" * 32, digest(canonical({"text": "result"})),
            digest(canonical([])), "handled")
        ack_token = source.token("worker")
        run = "b" * 32
        row = {"schema": 1, "run": run, "role": "worker", "closed": False,
               "finalized": False,
               "manifests": {"messages": [dataclasses.asdict(source)]},
               "selected": None,
               "effects": {"messages": {ack_token: "unresolved"}}}
        with self.assertRaisesRegex(Denied, "selection boundary"):
            settlement._validate(row, run, deployment=self.project.config.deployment)

    def test_ack_queue_must_be_declared(self):
        for target in (False, "missing"):
            with self.assertRaisesRegex(ConfigError, "must name a declared queue"):
                parse_queues({**QUEUES, "source": dict(QUEUES["source"], ack_queue=target)})

    def test_ack_queue_rejects_self_nested_and_non_host(self):
        with self.assertRaisesRegex(ConfigError, "must not name itself"):
            parse_queues({**QUEUES, "source": dict(QUEUES["source"], ack_queue="source")})
        nested = dict(QUEUES["handled"], ack_queue="source")
        with self.assertRaisesRegex(ConfigError, "must not set ack_queue"):
            parse_queues({**QUEUES, "handled": nested})
        for write in (["host", ACTOR], [ACTOR], ["operator"], ["host", "operator"], ["role:*"]):
            with self.subTest(write=write):
                bad = dict(QUEUES["handled"], write=write)
                with self.assertRaisesRegex(ConfigError, "must be host-only"):
                    parse_queues({**QUEUES, "handled": bad})
        for queue, field in (("source", "read"), ("handled", "read")):
            bad = dict(QUEUES[queue], read=[ACTOR])
            with self.subTest(queue=queue):
                with self.assertRaisesRegex(ConfigError, "must include host"):
                    parse_queues({**QUEUES, queue: bad})
        # The host-readable, host-write-only declaration is accepted.
        parse_queues(QUEUES)

    def test_ack_destination_schema_and_reference_policy_are_validated(self):
        parse_queues(QUEUES)
        open_body = dict(QUEUES["handled"])
        open_body.pop("schema")
        parse_queues({**QUEUES, "handled": open_body})
        for field, change, error in (
                ("source_id", {"type": "string", "required": True}, "source_id"),
                ("source_refs_digest", None, "source_refs_digest"),
                ("source_refs_digest", {"type": "digest", "required": False}, "source_refs_digest"),
                ("principal", {"type": "principal", "required": False}, "principal"),
                ("source_queue", {"type": "string", "values": ["other"], "required": True},
                 "must allow"),
                ("source_queue", {"type": "string", "max": 3, "required": True}, "too short")):
            schema = dict(ACK_SCHEMA)
            if change is None:
                del schema[field]
            else:
                schema[field] = change
            bad = dict(QUEUES["handled"], schema=schema)
            with self.subTest(field=field, change=change):
                with self.assertRaisesRegex(ConfigError, error):
                    parse_queues({**QUEUES, "handled": bad})
        extra = dict(ACK_SCHEMA, proof={"type": "string", "required": True})
        with self.assertRaisesRegex(ConfigError, "required field"):
            parse_queues({**QUEUES, "handled": dict(QUEUES["handled"], schema=extra)})
        capped = dict(QUEUES["handled"])
        capped.pop("retain_days")
        capped["retain_last"] = 1
        with self.assertRaisesRegex(ConfigError, "retain_last"):
            parse_queues({**QUEUES, "handled": capped})

    def until_ack(self, **changes):
        queues = dict(QUEUES, source=dict(QUEUES["source"], until_ack=True, wake=[ACTOR]) | changes,
                      alternate=QUEUES["handled"])
        self.config = dataclasses.replace(self.config, queues=parse_queues(queues))
        self.project = Project(self.config, self.project.name)
        self.store = self.project.kernel_queues

    def test_until_ack_reopens_after_omission_and_settles_on_event_retry(self):
        self.until_ack()
        src = self.seed()

        def dispatch(select):
            def act(ctx, prompt, *_):
                [row] = next(q["messages"] for q in json.loads(prompt)["queues"]
                             if q["queue"] == "source")
                self.assertEqual(row["ack_token"], token(src))
                ctx.handle("finish", dict(FINISH, ack_events=[token(src)] if select else []))
            result = Engine(self.config, driver=ScriptDriver(act)).run(
                self.project, "worker", event_trigger=True)
            self.assertEqual(result["status"], "completed")

        dispatch(False)
        self.assertTrue(self.store.delivered("source", src["seq"], ACTOR))
        self.assertTrue(self.store.due("source", ACTOR))
        self.assertEqual(self.store.read("source", ACTOR)["messages"][0]["id"], src["id"])
        dispatch(True)
        self.assertEqual(self.acks()[0]["id"], token(src)[:32])
        with patch.object(self.store, "_message", side_effect=AssertionError("expected skip")):
            self.assertFalse(self.store.due("source", ACTOR))
        self.assertEqual(self.store.pending("source", "role:searcher")["count"], 1)
        self.assertEqual(self.store.read("source", ACTOR, cursor=0)["messages"][0]["id"], src["id"])
        self.store._skip_path("source", ACTOR, "handled").unlink()
        self.assertEqual(self.store.pending("source", ACTOR)["count"], 0)

    def test_until_ack_rechecks_grants_destination_and_retired_receipt(self):
        src = self.seed()
        self.store.message(src["id"], ACTOR, unit="before")
        source = message_acks.Source.bind(src, "handled")
        self.until_ack(read=["host", "role:searcher"], wake=["role:searcher"])
        with self.assertRaises(Denied):
            source.append(self.store, "worker", token(src))
        self.until_ack()
        self.assertTrue(self.store.due("source", ACTOR))
        source.append(self.store, "worker", token(src))
        self.assertFalse(self.store.due("source", ACTOR))
        old = self.store
        self.until_ack(ack_queue="alternate")
        self.assertTrue(self.store.due("source", ACTOR))
        with self.assertRaises(Denied):
            source.append(self.store, "worker", token(src))
        old.remove(token(src)[:32], "host")
        self.assertTrue(old.due("source", ACTOR))
        old.remove(src["id"], "host")
        self.assertFalse(old.due("source", ACTOR))

    def test_until_ack_delayed_delivery_and_mismatched_receipt(self):
        self.until_ack()
        early, due = "2025-01-01T00:00:00Z", "2025-01-02T00:00:00Z"
        src = self.seed(now=early, deliver_at=due)
        self.store.read("source", ACTOR, now=due, unit="delivered")
        self.assertIsNotNone(self.store.next_delivery("source", ACTOR, now=early))
        source = message_acks.Source.bind(src, "handled")
        wrong = source.body("role:searcher", token(src))
        self.store.append("handled", wrong, "host", refs=[src["id"]], id=token(src)[:32])
        self.assertTrue(self.store.due("source", ACTOR, now=due))

    def test_until_ack_needs_retained_receipts(self):
        with self.assertRaisesRegex(ConfigError, "needs ack_queue"):
            parse_queues({"thread": dict(QUEUES["thread"], until_ack=True)})
        with self.assertRaisesRegex(ConfigError, "retain acknowledgements"):
            self.until_ack(ack_queue="thread")
