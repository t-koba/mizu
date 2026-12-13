"""Optional descriptive scope: inherited when omitted, changeable anytime."""

from support import Fixture, bind_delivery
from mizu.errors import Denied


class WorkItemScopeTests(Fixture):
    """Scope is holder descriptive text, not product authorization.

    It is inherited when omitted and may change with any transition
    including bind or completion, without a reason.
    """

    def setUp(self):
        super().setUp()
        self.store = self.project.work_items
        self.serial = 0

    def decide(self, scope=None, action="accept", reason="reviewed"):
        """Create an item as a writer would after reading a message."""
        self.serial += 1
        options = {} if scope is None else {"scope": scope}
        item = self.store.create(idempotency_key=f"scoped-{self.serial}", title="Scoped work",
                                 actor="worker", description=reason, **options)["record"]["work_item"]
        return {"work_item": item}

    def snapshot(self):
        """Publish one verified snapshot of the presented workspace."""
        store = self.project.snapshots
        captured = store.capture_files(self.project.workspace)
        verification = {"passed": True, "code_digest": captured["code_digest"], "run": "run-1"}
        snapshot = store.create(captured, goal="Goal", state="State", run="run-1",
                                outcome="done", summary="Verified", verification=verification)
        store.publish(snapshot)
        return snapshot

    def change(self, item_id, rev, status="doing", **kwargs):
        return self.store.transition(item_id, expected_rev=rev, status=status,
                                     actor=kwargs.pop("actor", "worker"), **kwargs)

    def test_decision_without_a_scope_keeps_the_legacy_shape(self):
        decision = self.decide()
        self.assertNotIn("scope", decision)
        self.assertNotIn("scope", decision["work_item"])
        self.assertIsNone(self.store.get(decision["work_item"]["id"]).get("scope"))

    def test_closure_inherits_the_scope(self):
        scope = "Keep the CI cell timeout at 30 minutes."
        decision = self.decide(scope=scope)
        item_id = decision["work_item"]["id"]
        doing = self.change(item_id, 1, reason="Started")
        self.assertEqual(doing["scope"], scope)
        snapshot = self.snapshot()
        bind_delivery(self.project, item_id, snapshot["id"], expected_rev=2)
        closed = self.change(item_id, 3, status="done", reason="Verified",
                             snapshot_id=snapshot["id"])
        self.assertEqual(closed["scope"], scope)
        self.assertEqual(self.store.get(item_id)["scope"], scope)

    def test_a_scope_change_is_its_own_recorded_event(self):
        first = "Keep the CI cell timeout at 30 minutes."
        second = "Raise the CI cell timeout to 60 minutes."
        decision = self.decide(scope=first)
        item_id = decision["work_item"]["id"]
        changed = self.change(item_id, 1, scope=second)
        self.assertEqual(changed["scope"], second)
        history = self.store.explain(item_id)["history"]
        # The seed states the scope and the revision states the change.
        self.assertEqual([record["scope"] for record in history], [first, second])
        item = self.store.explain(item_id)["item"]
        self.assertEqual(item["scope"], second)
        self.assertEqual(item["rev"], 2)
        # The change is visible in the item's history, not only in prose.
        self.assertEqual(self.store.get(item_id)["scope"], second)

    def test_a_closure_may_change_the_scope(self):
        scope = "Keep the CI cell timeout at 30 minutes."
        decision = self.decide(scope=scope)
        item_id = decision["work_item"]["id"]
        self.change(item_id, 1)
        snapshot = self.snapshot()
        bind_delivery(self.project, item_id, snapshot["id"], expected_rev=2)
        changed = "Raise the CI cell timeout to 60 minutes."
        closed = self.change(item_id, 3, status="done", reason="Verified",
                             scope=changed, snapshot_id=snapshot["id"])
        self.assertEqual(closed["scope"], changed)
        self.assertEqual(closed["delivery"]["snapshot_id"], snapshot["id"])
        self.assertEqual(self.store.get(item_id)["scope"], changed)

    def test_binding_may_change_the_scope(self):
        scope = "Keep the CI cell timeout at 30 minutes."
        decision = self.decide(scope=scope)
        item_id = decision["work_item"]["id"]
        self.change(item_id, 1)
        snapshot = self.snapshot()
        changed = "Raise the CI cell timeout to 60 minutes."
        bound = self.change(item_id, 2, snapshot_id=snapshot["id"], scope=changed)
        self.assertEqual(bound["scope"], changed)
        self.assertEqual(bound["delivery"]["snapshot_id"], snapshot["id"])
        self.assertEqual(set(bound["delivery"]), {"snapshot_id", "code_digest", "binding_rev"})
        closed = self.change(item_id, 3, status="done", reason="Verified",
                             snapshot_id=snapshot["id"])
        self.assertEqual(closed["scope"], changed)

    def test_a_closure_of_an_item_without_a_scope_may_state_one(self):
        decision = self.decide()
        item_id = decision["work_item"]["id"]
        snapshot = self.snapshot()
        self.change(item_id, 1, scope="Deliver the bounded receipt.")
        bind_delivery(self.project, item_id, snapshot["id"], expected_rev=2)
        closed = self.change(item_id, 3, status="done", reason="Verified", snapshot_id=snapshot["id"])
        self.assertEqual(closed["scope"], "Deliver the bounded receipt.")
        self.assertEqual(self.store.get(item_id)["scope"], "Deliver the bounded receipt.")

    def test_closure_may_introduce_a_scope_at_completion(self):
        decision = self.decide()
        item_id = decision["work_item"]["id"]
        self.change(item_id, 1)
        snapshot = self.snapshot()
        bind_delivery(self.project, item_id, snapshot["id"], expected_rev=2)
        closed = self.change(item_id, 3, status="done", reason="Verified",
                             scope="Deliver the bounded receipt.", snapshot_id=snapshot["id"])
        self.assertEqual(closed["scope"], "Deliver the bounded receipt.")

    def test_a_transition_without_a_scope_inherits_it(self):
        scope = "Keep the CI cell timeout at 30 minutes."
        decision = self.decide(scope=scope)
        item_id = decision["work_item"]["id"]
        first = self.change(item_id, 1)
        self.assertEqual(first["scope"], scope)
        second = self.change(item_id, 2, status="blocked", reason="Waiting",
                             wait={"kind": "code_change"})
        self.assertEqual(second["scope"], scope)
        third = self.change(item_id, 3, status="doing", reason="Resumed")
        self.assertEqual(third["scope"], scope)
        self.assertEqual(self.store.get(item_id)["scope"], scope)

    def test_old_delivery_shape_with_scope_digest_is_refused(self):
        from support import history_write_json as write_json
        from mizu.fs import canonical, digest
        scope = "Keep the CI cell timeout at 30 minutes."
        decision = self.decide(scope=scope)
        item_id = decision["work_item"]["id"]
        doing = self.change(item_id, 1)
        snapshot = self.snapshot()
        bound = self.change(item_id, 2, snapshot_id=snapshot["id"])
        self.assertNotIn("scope_digest", bound["delivery"])
        path = self.project.root / "work-items" / item_id / "3.json"
        legacy = {**bound, "delivery": {**bound["delivery"],
                                        "scope_digest": digest(canonical(scope))}}
        write_json(path, legacy)
        for read in (lambda: self.store.get(item_id), self.store.page_open_readonly,
                     lambda: self.store.explain(item_id)):
            with self.assertRaises(Denied):
                read()

    def test_created_work_carries_its_scope(self):
        created = self.store.create(idempotency_key="scoped", title="Self-directed work",
                                    actor="worker", scope="Deliver the bounded receipt.")
        seed = created["record"]["work_item"]
        self.assertEqual(seed["scope"], "Deliver the bounded receipt.")
        self.assertEqual(self.store.get(seed["id"])["scope"], "Deliver the bounded receipt.")
        # The scope is part of the immutable creation request.
        with self.assertRaisesRegex(Denied, "Conflicting"):
            self.store.create(idempotency_key="scoped", title="Self-directed work",
                              actor="worker")

    def test_created_work_without_a_scope_keeps_the_legacy_shape(self):
        created = self.store.create(idempotency_key="plain", title="Self-directed work",
                                    actor="worker")
        seed = created["record"]["work_item"]
        self.assertNotIn("scope", seed)
        doing = self.change(seed["id"], 1)
        self.assertIsNone(doing["scope"])

    def test_the_page_rows_show_the_scope_in_force(self):
        scope = "Keep the CI cell timeout at 30 minutes."
        decision = self.decide(scope=scope)
        item_id = decision["work_item"]["id"]
        self.change(item_id, 1, reason="Started")
        page = self.store.page_open_readonly(limit=10)
        row = next(r for r in page["items"] if r["id"] == item_id)
        self.assertEqual(row["scope_preview"], scope)
        self.assertFalse(row["scope_truncated"])
        snapshot = self.snapshot()
        bind_delivery(self.project, item_id, snapshot["id"], expected_rev=2)
        self.change(item_id, 3, status="done", reason="Verified", snapshot_id=snapshot["id"])
        closed = self.store.page_closed_readonly(limit=10)
        crow = next(r for r in closed["items"] if r["id"] == item_id)
        self.assertEqual(crow["scope_preview"], scope)
        self.assertFalse(crow["scope_truncated"])

    def test_a_scope_change_needs_no_reason_even_at_the_same_status(self):
        first = "Keep the CI cell timeout at 30 minutes."
        second = "Raise the CI cell timeout to 60 minutes."
        decision = self.decide(scope=first)
        item_id = decision["work_item"]["id"]
        self.change(item_id, 1)
        # A scope edit needs no reason, even at the same status.
        changed = self.change(item_id, 2, status="doing", scope=second)
        self.assertEqual(changed["scope"], second)
        history = self.store.explain(item_id)["history"]
        self.assertEqual([record["scope"] for record in history],
                         [first, first, second])
        edited = self.change(item_id, 3, status="doing", scope="Raise it to 90 minutes.")
        self.assertEqual(edited["scope"], "Raise it to 90 minutes.")
