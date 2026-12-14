"""The shipped template and example userland share the core queue model."""
import json
from dataclasses import replace
import tomllib
import unittest
from pathlib import Path

import support  # noqa: F401  (puts src on the path)
from mizu.kernel import parse_queues

ROOT = Path(__file__).resolve().parents[1]
NAMES = {"proposals", "questions", "notices", "work", "work_history", "worker_resolutions", "resolution_acks"}


def declarations(path):
    return parse_queues(tomllib.loads(path.read_text(encoding="utf-8"))["queues"])


class ShippedQueueDeclarations(unittest.TestCase):
    def test_template_and_example_declare_the_core_queues(self):
        shipped = declarations(ROOT / "config/config.example.toml")
        example = declarations(ROOT / "examples/development/queues.toml")
        for path in ('config/config.example.toml', 'examples/development/queues.toml'):
            document = tomllib.loads((ROOT / path).read_text(encoding='utf-8'))
            self.assertEqual(document['work_tools'], {'source': 'work_history'})
            self.assertEqual(document['queue_consumers'], {'worker_resolutions': {
                'source': 'work_history', 'evaluators': ['publication_ci', 'object_resolved',
                                                        'code_change', 'snapshot_identity']},
                'observer_ready': {'source': 'work_history', 'evaluators': ['ready_set'],
                                   'roles': ['searcher', 'reviewer']}})
        self.assertEqual(set(shipped), NAMES)
        self.assertEqual(set(example), NAMES | {"work_wait_results", "work_wait_result_acks",
                                                "work_catalog", "work_catalog_activations",
                                                "work_catalog_activation_aborts",
                                                "work_catalog_retirements", "work_lineage", "work_open_requests",
                                                "work_open_results", "worker_reminders"})

        # Questions are threads: the operator may answer, with no wake list.
        self.assertEqual(shipped["questions"], example["questions"])
        self.assertEqual(shipped["worker_resolutions"], example["worker_resolutions"])
        self.assertEqual(shipped["work_history"], example["work_history"])
        history = shipped["work_history"]
        self.assertEqual(history.write, ("host",))
        self.assertEqual(history.read, ("host",))
        self.assertEqual(history.wake, ())
        self.assertEqual(history.retain_days, 0)
        self.assertIsNone(history.retain_last)
        self.assertEqual(history.replace, ())
        self.assertEqual(history.remove, ())
        self.assertFalse(history.until_ack)
        self.assertIsNone(history.ack_queue)
        self.assertEqual(set(history.fields), {"item", "ordinal", "record", "status"})
        self.assertEqual(history.query_indexes, ())
        self.assertEqual(history.fields["item"].type, "string")
        self.assertTrue(history.fields["item"].required)
        self.assertEqual(history.fields["item"].max, 35)
        self.assertEqual(history.fields["ordinal"].type, "integer")
        self.assertTrue(history.fields["ordinal"].required)
        self.assertEqual(history.fields["ordinal"].min, 1)
        self.assertEqual(history.fields["ordinal"].max, 257)
        self.assertEqual(history.fields["record"].type, "string")
        self.assertTrue(history.fields["record"].required)
        self.assertEqual(history.fields["record"].max, 131593)
        self.assertEqual(history.fields["status"].type, "string")
        self.assertFalse(history.fields["status"].required)
        self.assertEqual(history.fields["status"].max, 7)
        self.assertEqual(history.fields["status"].values,
                         ("open", "doing", "blocked", "done", "dropped"))
        self.assertEqual(shipped["resolution_acks"], example["resolution_acks"])
        # The development example adds continued only to userland work policy.
        self.assertEqual(shipped["work"].fields["status"].values,
                         ("open", "doing", "blocked", "done", "dropped"))
        self.assertEqual(example["work"].fields["status"].values,
                         ("open", "doing", "blocked", "done", "dropped", "continued"))
        self.assertEqual(set(example["work"].write), {"role:worker", "host", "operator"})
        # The development example alone audits worker deliveries for the operator.
        self.assertEqual(dict(shipped["work"].delivery_audit), {})
        self.assertEqual(dict(example["work"].delivery_audit), {"operator": ("role:worker",)})
        example_work = replace(
            example["work"],
            write=shipped["work"].write,
            fields={**example["work"].fields, "status": shipped["work"].fields["status"]},
            delivery_audit=shipped["work"].delivery_audit)
        self.assertEqual(shipped["work"], example_work)
        catalog = example["work_catalog"]
        self.assertEqual(catalog.query_indexes, ("item", "kind"))
        self.assertEqual(catalog.retain_days, 0)
        self.assertEqual(catalog.write, ("role:worker",))
        self.assertEqual(catalog.remove, ("role:worker",))
        self.assertEqual(catalog.replace, ())
        self.assertEqual(catalog.wake, ())
        activations = example["work_catalog_activations"]
        self.assertEqual(activations.query_indexes, ("candidate", "item", "kind"))
        self.assertEqual(activations.query_live_indexes, ("item", "kind"))
        self.assertEqual(activations.retain_days, 0)
        self.assertEqual(activations.operation_retain_days, 30)
        self.assertEqual(set(activations.read), {"role:*", "operator", "host"})
        self.assertEqual(activations.write, ("role:worker",))
        self.assertEqual(activations.remove, ("role:worker",))
        self.assertEqual(activations.replace, ())
        self.assertEqual(activations.wake, ())
        aborts = example["work_catalog_activation_aborts"]
        self.assertEqual(aborts.query_indexes, ("candidate", "item", "kind"))
        self.assertEqual(aborts.query_live_indexes, ("item", "kind"))
        self.assertEqual(aborts.retain_days, 0)
        self.assertEqual(aborts.operation_retain_days, 30)
        self.assertEqual(set(aborts.read), {"role:*", "operator", "host"})
        self.assertEqual(aborts.write, ("role:worker",))
        self.assertEqual(aborts.remove, ("role:worker",))
        self.assertEqual(aborts.replace, ())
        self.assertEqual(aborts.wake, ())
        self.assertEqual(set(activations.fields), {"kind", "item", "seed_event", "candidate", "event_id", "part", "count", "digest", "chunk"})
        self.assertEqual(activations.fields["kind"].values, ("activation",))
        self.assertEqual(activations.fields["chunk"].max, 196608)
        self.assertEqual(activations.fields["part"].min, 0)
        self.assertEqual(activations.fields["part"].max, 7)
        self.assertEqual(activations.fields["count"].min, 1)
        self.assertEqual(activations.fields["count"].max, 8)
        self.assertEqual(activations.fields["digest"].type, "digest")
        retirements = example["work_catalog_retirements"]
        self.assertEqual(retirements.query_indexes, ("candidate",))
        self.assertEqual(retirements.retain_days, 31)
        self.assertTrue(retirements.expire_unread)
        self.assertEqual(retirements.expire_with_ref_targets, ("work_catalog",))
        self.assertIn("role:*", retirements.read)
        self.assertEqual(catalog.operation_retain_days, 30)
        self.assertEqual(retirements.operation_retain_days, 30)
        self.assertGreater(retirements.retain_days, catalog.operation_retain_days)
        self.assertEqual(retirements.write, ("role:worker",))
        self.assertEqual(retirements.remove, ())
        self.assertEqual(retirements.replace, ())
        self.assertEqual(retirements.wake, ())
        self.assertEqual(set(retirements.fields), {"kind", "item", "seed_event", "candidate", "completion"})
        self.assertEqual(retirements.fields["kind"].values, ("retirement",))
        self.assertEqual(example["work_lineage"].query_indexes,
                         ("source_event", "source_item", "target_item"))
        reminders = example["worker_reminders"]
        self.assertEqual((reminders.write, reminders.read, reminders.wake),
                         (("role:worker", "host"), ("role:worker",), ("role:worker",)))
        self.assertTrue(reminders.generic_write)
        self.assertTrue(reminders.independent_delivery)
        self.assertTrue(reminders.fields["text"].required)
        self.assertEqual(reminders.fields["text"].max, 2048)
        open_requests = example["work_open_requests"]
        self.assertEqual((open_requests.write, open_requests.read, open_requests.wake),
                         (("operator",), ("role:worker", "operator", "host"), ("role:worker",)))
        self.assertEqual((open_requests.retain_days, open_requests.replace, open_requests.remove),
                         (0, (), ("operator",)))
        self.assertEqual(open_requests.operation_retain_days, 30)
        self.assertEqual(open_requests.query_indexes, ("item",))
        open_results = example["work_open_results"]
        self.assertEqual((open_results.write, open_results.read, open_results.wake),
                         (("role:worker",), ("operator", "host", "role:worker"), ()))
        self.assertEqual((open_results.retain_days, open_results.replace, open_results.remove),
                         (0, (), ("operator",)))
        self.assertEqual(open_results.operation_retain_days, 30)
        self.assertEqual(set(open_results.fields),
                         {"request", "item", "expected_rev", "outcome", "observed_rev", "transition"})
        for label, queues in (("template", shipped), ("example", example)):
            with self.subTest(source=label):
                self.assertEqual(queues["work"].retain_days, 0)
                self.assertEqual(queues["work"].query_indexes, ("item",))
                self.assertEqual(queues["work"].remove, ("host", "operator"))
                self.assertFalse(queues["work"].generic_write)
                self.assertTrue(queues["proposals"].generic_write)
                self.assertTrue(queues["questions"].generic_write)
        for label, queues in (("template", shipped), ("example", example)):
            with self.subTest(source=label):
                self.assertFalse(queues["notices"].generic_write)
        self.assertTrue(example["work_catalog"].generic_write)
        self.assertTrue(example["work_catalog_activations"].generic_write)
        self.assertTrue(example["work_catalog_activation_aborts"].generic_write)
        self.assertTrue(example["work_catalog_retirements"].generic_write)
        self.assertTrue(example["work_lineage"].generic_write)
        self.assertTrue(example["work_open_results"].generic_write)
        self.assertFalse(example["work_wait_results"].generic_write)
        self.assertFalse(example["work_open_requests"].generic_write)
        for label, queues in (("template", shipped), ("example", example)):
            with self.subTest(source=label):
                self.assertIn("operator", queues["questions"].write)
                self.assertEqual(queues["questions"].wake, ())
                self.assertIn("answer", queues["questions"].fields)
                self.assertFalse(queues["questions"].fields["question"].required)
                self.assertFalse(queues["questions"].fields["default"].required)

        for label, fields in (("template", shipped["work"].fields),
                              ("example", example["work"].fields)):
            with self.subTest(source=label):
                self.assertEqual(fields["kind"].values,
                                 ("item", "transition", "wait", "completion"))
                expected = ("open", "doing", "blocked", "done", "dropped")
                if label == "example":
                    expected += ("continued",)
                self.assertEqual(fields["status"].values, expected)
                self.assertEqual(fields["holder"].type, "principal")
                self.assertEqual(fields["body"].type, "string")
                self.assertEqual(fields["body"].max, 32768)
                self.assertEqual(fields["rev"].min, 1)
                self.assertEqual(fields["rev"].max, 256)
                self.assertEqual(fields["checks"].max_items, 64)
                self.assertEqual(fields["smoke_refs"].type, "list")
                self.assertEqual(fields["smoke_refs"].max_items, 64)
                self.assertEqual(fields["smoke_refs"].item.type, "string")
                self.assertEqual(fields["smoke_refs"].item.max, 32)

    def test_development_completion_policy_matches_shipped_default(self):
        config = tomllib.loads(
            (ROOT / "config/config.example.toml").read_text(encoding="utf-8"))
        work = " ".join(
            (ROOT / "examples/development/policies/messages.md")
            .read_text(encoding="utf-8").split("## work", 1)[1].split())
        default = config["completion_evidence"]["default"]
        self.assertEqual(default, "verified_snapshot_v1")
        self.assertIn(f"`role:worker` uses `{default}` by default", work)
        self.assertIn("a `done` transition needs a delivery binding", work)
        self.assertIn("`holder_attestation_v1` is an explicit per-role opt-in", work)

    def test_live_work_authoring_procedure_is_cutover_gated_and_ordered(self):
        policy = (ROOT / "examples/development/policies/messages.md").read_text(encoding="utf-8")
        work = " ".join(policy.split("## work", 1)[1].split()).lower()
        self.assertNotIn("use generic `queue_write` to create a native thread", work)
        self.assertIn("native work tools remain the current authority", work)
        self.assertIn("generic `queue_write` to `work` is refused", work)
        self.assertIn("userland writer wiring and cutover are not established", work)
        for instruction in (
                "before cutover, only host-authored conversion messages go in `work`",
                '`status="open"` and no holder',
                "each work event gets its own caller-supplied 32-hex message id",
                "for each update, append one `transition` at rev+1 with a ref to the current thread tail",
                "in archival chains, every blocked seed or transition must be followed by its same-revision `wait` before another event or the end of the thread; a doing wait is optional",
                "a live blocked transition instead carries its normalized wait in the same message, so it never needs a companion `wait`",
                "in an archival chain, every closing transition must be followed immediately by a same-revision `completion` receipt",
                "a live `done` transition carries its digest-bound completion proof inline and has no separate `completion` receipt; a live `dropped` transition is itself the proof-free completion and requires a reason",
                "the archival companion receipts described above apply only to archival chain records",
                "append its exact outgoing lineage edge only after that transition, receipt and target state exist",
                "retry its exact id, body and refs; the queue accepts an exact retry and refuses changed content or refs under that id",
                "role policy chooses statuses, wait criteria and completion procedure; replay establishes authenticated record evidence"):
            with self.subTest(instruction=instruction):
                self.assertIn(instruction, work)

    def test_outside_fact_work_waits_use_visible_messages_and_waking_queues(self):
        sources = (ROOT / "config/config.example.toml",
                   ROOT / "examples/development/queues.toml")
        for source in sources:
            queues = declarations(source)
            for name in ("proposals", "notices"):
                with self.subTest(source=source.name, queue=name):
                    self.assertIn("role:worker", queues[name].wake)
        policy = (ROOT / "examples/development/policies/messages.md").read_text(encoding="utf-8")
        work = " ".join(policy.split("## work", 1)[1].split()).lower()
        self.assertIn("the dedicated store remains authoritative", work)
        self.assertIn("the work queue grant is limited to `role:worker`, `host` and `operator`, not `role:*`", work)
        self.assertIn("immediately delivered `kind=wait` message", work)
        self.assertIn("`body` is a string containing json text", work)
        self.assertIn("encode the object as json text", work)
        self.assertIn("decode that string before interpreting it", work)
        self.assertIn("do not set `deliver_at`", work)
        self.assertIn("both shipped `work` declarations use `retain_days = 0`", work)
        self.assertIn("only `host` and `operator` may explicitly remove conversion messages", work)
        self.assertIn("only when no conversion proof or cutover depends on them", work)
        self.assertIn("do not remove a message while its item is open", work)
        self.assertIn("once `work` is authoritative", work)
        self.assertIn("native live threads, even before cutover", work)
        self.assertIn("each transition, wait or completion refers to the immediately preceding work message", work)
        self.assertIn("only evidence-bearing wait resolutions and", work)
        self.assertIn("[operator open requests](#work_open_requests) add a second ref", work)
        open_requests = " ".join(policy.split("## work_open_requests", 1)[1]
                                  .split("## work_open_results", 1)[0].split()).lower()
        self.assertIn("plan_request_retirement", open_requests)
        self.assertIn("remove the request first and its result second", open_requests)
        self.assertIn("never remove the result first", open_requests)
        self.assertIn("successful requests stay live", open_requests)
        self.assertIn("older immutable results lack those fields", open_requests)
        self.assertIn("complete incoming-reference scan", open_requests)
        open_results = " ".join(policy.split("## work_open_results", 1)[1].split()).lower()
        self.assertIn("existing immutable results written before `item` and `expected_rev` were added", open_results)
        self.assertIn("does not rewrite receipts", open_results)
        self.assertIn("include the seed message's id in `refs`", work)
        self.assertIn("this delivers that direct message, not its descendant", work)
        self.assertIn("the `work_view.py` cli is an operator-run proof reader", work)
        self.assertIn("never the cli or host configuration", work)
        self.assertIn("`message_refs` exposes reachable edges, not an exhaustive item listing", work)
        self.assertIn("role-granted, non-consuming `queue_query`", work)
        query = json.loads(policy.split("```json\n", 1)[1].split("```", 1)[0])
        self.assertEqual(query, {
            "scope": {"field": "body.item", "value": "ITEM_ID"},
            "select": ["seq", "id", "author", "at", "removed", "message"],
        })
        self.assertIn("complete `body` and `refs`", work)
        self.assertIn("an indexed tombstone for this item makes replay unknown unless a later live", work)
        self.assertIn("v1/v2 archival chain events or seals", work)
        self.assertIn("if the refs bound cannot cover every candidate", work)
        self.assertIn("creates no delivery fact", work)
        self.assertIn("keep the exact same query and pass each returned `next`", work)
        self.assertIn("require the same `view_at` throughout", work)
        self.assertIn("`next` is null and `pending` and `more` are both false", work)
        self.assertIn("the pure `work_view.project_query_pages` replay helper", work)
        self.assertIn("an exhausted query with no view for the item is still unknown", work)
        self.assertIn("a missing query grant, a failed or incomplete cursor chain", work)
        self.assertIn("a removed row or null `message`, an inconsistent page", work)
        self.assertIn("wait state unknown. do not infer absence or satisfaction; keep the item visible", work)
        self.assertIn("replay the full lifecycle before ranking", work)
        self.assertIn("invalid sealed/live history refuses even against newer inventory", work)
        self.assertIn("invalid archival v1 chain is excluded", work)
        self.assertIn("reminder to re-read", work)
        lineage = " ".join(policy.split("## work_lineage", 1)[1].split()).lower()
        self.assertIn("source_event` for exact continuation proofs", lineage)
        self.assertIn("instead of walking sibling successors", lineage)
        self.assertIn("readers may refuse between appends until both completion and edge are visible", lineage)
        self.assertIn("retry with the same id and exact body", lineage)
        self.assertIn("repeats bounded `incoming` reads", lineage)
        self.assertIn("visited-id set to handle merges or cycles", lineage)
        catalog = " ".join(policy.split("## work_catalog", 1)[1].split("## work_lineage")[0].split()).lower()
        for instruction in (
                "use `work_catalog.retirement_write` to freshly validate",
                "write that receipt exactly before `queue_remove`",
                "remove the candidate only if `queue_write` returns that exact live receipt",
                "bodyless retry receipt or uncertain result leaves the candidate in place",
                "retry the exact id, body and refs",
                "separate `work_catalog_retirements` queue",
                "work_catalog.existing_candidate_write",
                "caller must separately establish source/queue equality and quiescence",
                "planning does not write anything, prove bulk coverage or change work authority",
                "minimum age of 31 days",
                "`expire_unread = true`",
                '`expire_with_ref_targets = ["work_catalog"]`',
                "candidate tombstone in the same durable cleanup",
                "one fresh bounded recheck of the catalog index filtered to that exact candidate id",
                "active work never ages out",
                "only `role:worker` may write receipts",
                "refs` exactly `[candidate, completion]`",
                "work-catalog-retirement-v1",
                "exactly one complete, live, authenticated receipt by indexed `body.candidate`",
                "terminal completion belongs to that candidate generation",
                "older generation receipt after a valid done-to-open reopen",
                "continued` terminal qualifies only when its exact outgoing edge replays",
                "removed, duplicate, malformed or incomplete evidence is always an error",
                "64 pages of up to 64 rows by default"):
            with self.subTest(instruction=instruction):
                self.assertIn(instruction, catalog)
        readme = (ROOT / "examples/development/README.md").read_text(encoding="utf-8")
        flat_readme = " ".join(readme.split())
        self.assertIn("The `work` queue is a projection until the stage-3 work-item lifecycle cutover",
                      flat_readme)
        self.assertIn("remain evidence or advisory indexes, never lifecycle authority", flat_readme)
        self.assertIn("A burst of live candidates or still-retained receipts can exceed that bound",
                      flat_readme)
        self.assertIn("Active candidates never expire by age", flat_readme)
        self.assertIn("only the host or operator can remove conversion evidence", flat_readme)
        self.assertIn("only when no conversion proof or cutover depends on it", flat_readme)
        self.assertIn("projection until the work-item lifecycle cutover", flat_readme)
        migration = " ".join((ROOT / "docs/os-migration.md").read_text(
            encoding="utf-8").split())
        self.assertIn("shipped `work` declaration uses `retain_days = 0`", migration)
        self.assertIn("only host/operator explicit removal is granted before cutover", migration)
        self.assertIn("only when no conversion proof or cutover depends on those messages", migration)

    def test_policy_and_docs_describe_the_thread_model(self):
        policy = (ROOT / "policies/shared.md").read_text(encoding="utf-8")
        self.assertNotIn("`answers`", policy)
        self.assertIn("the operator's answer is a later message in `questions`", policy)
        self.assertIn("referring to that question", policy)
        docs = (ROOT / "docs/configuration.md").read_text(encoding="utf-8")
        self.assertIn("[queues.*]", docs)
        self.assertIn("`work` for stage-3 work messages", docs)
        self.assertIn("the dedicated work-item store stays authoritative", docs)
        scheduling = (ROOT / "docs/scheduling.md").read_text(encoding="utf-8")
        self.assertNotIn("`answers`", scheduling)
        self.assertIn("operator appends a referring answer in the same `questions` thread",
                      scheduling)
        for name in ("README.md", "docs/architecture.md", "docs/shared-records.md"):
            with self.subTest(doc=name):
                text = (ROOT / name).read_text(encoding="utf-8")
                self.assertNotIn("questions / answers /", text)
                self.assertNotIn("Questions, answers, notices and proposals", text)
                self.assertNotIn("Role questions, answers, notices and proposals", text)
                flat = " ".join(text.split())
                self.assertNotIn("questions, questions", flat)
                if name == "docs/architecture.md":
                    self.assertIn(
                        "proposal, decision, question, answer, notice and receipt flows now use declared queues and policy text",
                        flat,
                    )
                    self.assertIn(
                        "Stage 3 is not complete: the dedicated work-item ledger, waits, completion rules and readiness projection remain in `src/mizu`",
                        flat,
                    )
                    self.assertIn(
                        "the example converter and replay gate prepare and verify queue data but do not switch runtime authority",
                        flat,
                    )


if __name__ == "__main__":
    raise SystemExit(unittest.main())
