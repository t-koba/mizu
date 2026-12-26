"""The derived current-item view is exact, or it is not served."""
import json
from unittest.mock import patch

import support  # noqa: F401  (puts src on the path)
from support import Fixture
from mizu.fs import canonical, digest
from mizu.kernel.queues import QueueStore
from mizu_development.work_history import WorkItems, history_inventory
from mizu_development import closed_pages, work_changes, work_current_view
from mizu_development.work_queue_store import QueueWorkStore

KEYS = ("schema", "position", "head_id", "terminal_digest", "terminal_seq", "items")


class WorkCurrentViewTests(Fixture):
    def work(self):
        return self.project.work_items

    def replay(self):
        return {entry[0]: entry for _, entry in self.work().ledger_entries()}

    def seed(self, key):
        return self.work().create(idempotency_key=key, title=key.title(), actor="worker")["record"]["work_item"]

    def populate(self):
        """One item per shape the fold must reproduce: open, doing, blocked, terminal."""
        alpha, beta, gamma = self.seed("alpha"), self.seed("beta"), self.seed("gamma")
        self.work().transition(alpha["id"], expected_rev=1, status="doing", actor="worker")
        self.work().transition(beta["id"], expected_rev=1, status="blocked", actor="worker",
                               wait={"kind": "code_change"})
        self.work().transition(gamma["id"], expected_rev=1, status="dropped", actor="worker", reason="Unneeded")
        return alpha["id"], beta["id"], gamma["id"]

    def path(self):
        return self.work().root / work_current_view.NAME

    def stored(self):
        return json.loads(self.path().read_text())

    def test_rows_match_the_validating_replay(self):
        self.populate()
        expected = self.replay()
        self.assertEqual(work_current_view.rows(self.work()), expected)   # Built and stored.
        self.assertEqual(work_current_view.rows(self.work()), expected)   # Served unchanged.
        self.assertEqual(work_current_view.rows(self.work()), expected)
        self.assertEqual(self.stored()["position"], self.work().change_head())

    def test_an_append_is_folded_without_a_full_replay(self):
        alpha, beta, _ = self.populate()
        work_current_view.rows(self.work())
        self.work().transition(alpha, expected_rev=2, status="blocked", actor="worker",
                               wait={"kind": "code_change"})
        self.work().transition(beta, expected_rev=2, status="open", actor="worker")
        expected = self.replay()
        with patch.object(WorkItems, "ledger_entries", side_effect=AssertionError("replay")):
            served = work_current_view.rows(self.work())
        self.assertEqual(served, expected)

    def test_an_append_opens_only_the_new_messages(self):
        alpha, _, _ = self.populate()
        work_current_view.rows(self.work())
        position = self.work().change_head()
        self.work().transition(alpha, expected_rev=2, status="blocked", actor="worker",
                               wait={"kind": "code_change"})
        opened = []
        real = QueueStore._message

        def counting(store, queue, seq):
            opened.append(seq)
            return real(store, queue, seq)

        with patch.object(QueueStore, "_message", counting):
            work_current_view.rows(self.work())
        self.assertTrue(opened)
        self.assertTrue(all(seq > position for seq in opened), opened)

    def test_an_entry_that_cannot_fold_is_rebuilt_instead_of_failing(self):
        alpha, _, _ = self.populate()
        work_current_view.rows(self.work())
        payload = self.stored()
        payload["items"][alpha][0] = "not a work record"
        payload["digest"] = digest(canonical({key: payload[key] for key in KEYS}))
        self.path().write_text(canonical(payload).decode())
        # An append folds over the corrupted entry; the replay must replace it.
        self.work().transition(alpha, expected_rev=2, status="blocked", actor="worker",
                               wait={"kind": "code_change"})
        self.assertEqual(work_current_view.rows(self.work()), self.replay())
        self.assertEqual(json.loads(self.stored()["items"][alpha][0])["status"], "blocked")

    def test_a_malformed_view_is_ignored_and_rebuilt(self):
        self.populate()
        work_current_view.rows(self.work())
        payload = self.stored()
        payload["items"]["wi_" + "0" * 32] = ["{}", None, None, None, 1]
        self.path().write_text(json.dumps(payload))
        expected = self.replay()
        self.assertEqual(work_current_view.rows(self.work()), expected)
        self.assertNotIn("wi_" + "0" * 32, self.stored()["items"])

    def test_a_view_bound_to_another_head_is_not_served(self):
        self.populate()
        work_current_view.rows(self.work())
        payload = self.stored()
        payload["head_id"] = "0" * 32
        payload["digest"] = digest(canonical({key: payload[key] for key in KEYS}))
        self.path().write_text(canonical(payload).decode())
        expected = self.replay()
        self.assertEqual(work_current_view.rows(self.work()), expected)
        self.assertNotEqual(self.stored()["head_id"], "0" * 32)

    def test_a_view_ahead_of_the_history_is_not_served(self):
        self.populate()
        work_current_view.rows(self.work())
        payload = self.stored()
        payload["position"] = self.work().change_head() + 1
        payload["digest"] = digest(canonical({key: payload[key] for key in KEYS}))
        self.path().write_text(canonical(payload).decode())
        self.assertEqual(work_current_view.rows(self.work()), self.replay())
        self.assertEqual(self.stored()["position"], self.work().change_head())

    def test_positions_match_the_indexed_inventory(self):
        alpha, _, _ = self.populate()

        def check():
            positions, fence = work_current_view.positions(self.work())
            inventory = history_inventory(self.project.root, self.project.config.queues)
            self.assertEqual(positions,
                             {item_id: max(slots.values()) for item_id, slots in inventory.items()})
            self.assertEqual(fence, max(positions.values()))

        check()
        self.work().transition(alpha, expected_rev=2, status="blocked", actor="worker",
                               wait={"kind": "code_change"})
        check()

    def test_the_change_feed_reads_positions_from_the_view(self):
        alpha, _, _ = self.populate()
        cursor = work_changes.page(QueueWorkStore(self.project), limit=64)["next_cursor"]
        self.work().transition(alpha, expected_rev=2, status="blocked", actor="worker",
                               wait={"kind": "code_change"})
        with patch.object(WorkItems, "change_positions", side_effect=AssertionError("scan")):
            page = work_changes.page(QueueWorkStore(self.project), cursor=cursor, limit=64)
        self.assertEqual([row["item"]["id"] for row in page["items"]], [alpha])

    def terminal_file(self, item_id):
        directory = self.work().root / work_current_view.TERMINAL
        [path] = [path for path in directory.iterdir() if path.name.endswith(f".{item_id}.json")]
        return path

    def test_pages_read_only_the_side_they_ask_for(self):
        alpha, beta, gamma = self.populate()
        expected = self.replay()
        self.assertEqual(work_current_view.active(self.work()),
                         {alpha: expected[alpha], beta: expected[beta]})
        self.assertEqual(work_current_view.terminal(self.work()), {gamma: expected[gamma]})
        self.assertTrue(work_current_view.known(self.work(), alpha))
        self.assertTrue(work_current_view.known(self.work(), gamma))
        self.assertFalse(work_current_view.known(self.work(), "wi_" + "f" * 32))

    def test_a_closed_page_opens_only_the_records_it_returns(self):
        alpha = self.seed("alpha")
        self.work().transition(alpha["id"], expected_rev=1, status="doing", actor="worker")
        store = QueueWorkStore(self.project)

        def close(start, count):
            for index in range(start, start + count):
                item = self.seed(f"closed-{index}")
                self.work().transition(item["id"], expected_rev=1, status="dropped",
                                       actor="worker", reason="Unneeded")

        def measured(read):
            opened, listed = [], []
            original = work_current_view._read_terminal
            names = work_current_view._names

            def reading(work, name):
                opened.append(name)
                return original(work, name)

            def listing(work):
                listed.append(work)
                return names(work)

            with patch.object(work_current_view, "_read_terminal", reading), \
                    patch.object(work_current_view, "_names", listing):
                result = read()
            return result, len(opened), len(listed)

        def check(total):
            closed_pages.page(store, limit=3)  # Settle the view.
            page, opens, listings = measured(lambda: closed_pages.page(store, limit=3))
            self.assertEqual((page["total"], len(page["items"])), (total, 3))
            newest, opens, listings = measured(lambda: closed_pages.page_readonly(store, limit=3))
            self.assertEqual((newest["total"], len(newest["items"])), (total, 3))
            # The stored name carries status and order: only returned records
            # open, and the set is listed once however many items it holds.
            self.assertEqual((opens, listings), (3, 1))
            filtered, opens, listings = measured(
                lambda: closed_pages.page(store, limit=3, origin="no such origin"))
            self.assertEqual(filtered["total"], 0)
            # An origin is not in the name, so that filter reads every record -
            # but it still lists the set once.
            self.assertEqual((opens, listings), (total, 1))

        close(0, 12)
        check(12)
        close(12, 12)
        check(24)

    def test_closing_another_item_cannot_hide_a_missing_terminal_entry(self):
        alpha, _, gamma = self.populate()
        store = QueueWorkStore(self.project)
        closed_pages.page_readonly(store, limit=10)
        self.terminal_file(gamma).unlink()
        self.work().transition(alpha, expected_rev=2, status="dropped", actor="worker", reason="Finished")
        expected = {key for key, entry in self.replay().items() if entry[2] == "dropped"}
        for _ in range(2):
            page = closed_pages.page_readonly(store, limit=10)
            self.assertEqual({row["id"] for row in page["items"]}, expected)
            self.assertEqual(page["total"], len(expected))

    def test_a_record_the_stored_side_cannot_serve_comes_from_the_replay(self):
        _, _, gamma = self.populate()
        store = QueueWorkStore(self.project)
        closed_pages.page_readonly(store, limit=10)  # Build the view.
        self.terminal_file(gamma).unlink()
        # A read-only or full store cannot repair the view; the read still answers.
        with patch.object(work_current_view, "write_json", side_effect=OSError("read-only")):
            page = closed_pages.page_readonly(store, limit=10)
        self.assertIn(gamma, [row["id"] for row in page["items"]])

    def test_a_swapped_terminal_file_is_detected_by_the_set_digest(self):
        _, _, gamma = self.populate()
        self.assertIn(gamma, work_current_view.terminal(self.work()))
        stored = self.terminal_file(gamma)
        foreign = "wi_" + "e" * 32
        stored.rename(stored.with_name(stored.name.replace(gamma, foreign)))
        # A lost file plus another valid-named one: the count still matches,
        # so only a digest of the stored set can prove the view exact.
        self.assertFalse(foreign in work_current_view.terminal(self.work()))
        self.assertIn(gamma, work_current_view.terminal(self.work()))
        self.assertTrue(work_current_view.known(self.work(), gamma))

    def test_an_unwritable_view_still_answers_from_the_replay(self):
        _, _, gamma = self.populate()
        self.assertIn(gamma, work_current_view.terminal(self.work()))
        self.terminal_file(gamma).unlink()
        with patch.object(work_current_view, "write_json", side_effect=OSError("read-only")):
            served = work_current_view.terminal(self.work())
            known = work_current_view.known(self.work(), gamma)
        self.assertIn(gamma, served)
        self.assertTrue(known)

    def test_page_cost_does_not_follow_terminal_items(self):
        alpha = self.seed("alpha")
        self.work().transition(alpha["id"], expected_rev=1, status="doing", actor="worker")

        def closed(start, count):
            for index in range(start, start + count):
                item = self.seed(f"closed-{index}")
                self.work().transition(item["id"], expected_rev=1, status="dropped",
                                       actor="worker", reason="Unneeded")

        def built():
            count = []
            original = work_current_view._row
            with patch.object(work_current_view, "_row",
                              side_effect=lambda work, entry: (count.append(entry[0]),
                                                              original(work, entry))[1]):
                served = work_current_view.active(self.work())
            self.assertEqual(list(served), [alpha["id"]])
            return len(count)

        closed(0, 3)
        few = built()
        closed(3, 9)
        self.assertEqual(built(), few)
        self.assertEqual(few, 1)

    def test_one_change_writes_one_small_entry_file(self):
        alpha = self.seed("alpha")
        self.work().transition(alpha["id"], expected_rev=1, status="doing", actor="worker")
        for index in range(6):
            item = self.seed(f"closed-{index}")
            self.work().transition(item["id"], expected_rev=1, status="dropped",
                                   actor="worker", reason="Unneeded")
        work_current_view.active(self.work())
        writes = []
        original = work_current_view.write_json

        def record(path, value, **kwargs):
            writes.append((path.name, len(canonical(value))))
            return original(path, value, **kwargs)

        with patch.object(work_current_view, "write_json", record):
            self.work().transition(alpha["id"], expected_rev=2, status="blocked",
                                   actor="worker", wait={"kind": "code_change"})
            work_current_view.active(self.work())
        self.assertEqual([name for name, _ in writes], [work_current_view.NAME])
        self.assertLess(writes[0][1], 4096)

    def test_positions_opens_no_terminal_file(self):
        alpha = self.seed("alpha")
        opened = []

        def count():
            opened.clear()
            original = work_current_view._read_terminal

            def reading(work, name):
                opened.append(name)
                return original(work, name)

            with patch.object(work_current_view, "_read_terminal", reading):
                return work_current_view.positions(self.work())

        def closed(start, count_):
            for index in range(start, start + count_):
                item = self.seed(f"closed-{index}")
                self.work().transition(item["id"], expected_rev=1, status="dropped",
                                       actor="worker", reason="Unneeded")

        def cost():
            positions, fence = count()
            self.assertIn(alpha["id"], positions)
            # A terminal entry's sequence is in its stored name: a change
            # cursor never opens a closed record, however many exist.
            self.assertEqual(len(opened), 0)
            return fence

        closed(0, 3)
        few = cost()
        closed(3, 9)
        more = cost()
        self.assertGreater(more, few)

    def test_a_change_page_past_the_terminal_position_opens_no_terminal_file(self):
        alpha = self.seed("alpha")
        opened, listed = [], []

        def count(after):
            opened.clear()
            listed.clear()
            original = work_current_view._read_terminal
            names = work_current_view._names

            def listing(work):
                listed.append(work)
                return names(work)

            with patch.object(work_current_view, "_read_terminal",
                              side_effect=lambda work, name: (opened.append(name),
                                                              original(work, name))[1]), \
                    patch.object(work_current_view, "_names", listing):
                return work_current_view.positions(self.work(), after)

        def closed(start, count_):
            for index in range(start, start + count_):
                item = self.seed(f"closed-{index}")
                self.work().transition(item["id"], expected_rev=1, status="dropped",
                                       actor="worker", reason="Unneeded")

        def cost():
            positions, fence = count(None)  # A fresh cursor must consider every item.
            self.assertGreater(len(positions), 1)
            self.assertGreater(len(listed), 0)
            positions, skipped = count(fence)
            self.assertEqual(list(positions), [alpha["id"]])
            self.assertEqual(skipped, fence)
            # Past the fence neither a terminal file nor the stored set is read.
            self.assertEqual(len(opened), 0)
            self.assertEqual(len(listed), 0)

        closed(0, 3)
        cost()
        closed(3, 9)
        cost()
        self.work().transition(alpha["id"], expected_rev=1, status="doing", actor="worker")
        _, fence = count(None)
        positions, skipped = count(fence)
        self.assertEqual(skipped, fence)
        self.assertEqual(list(positions), [alpha["id"]])

    def test_an_open_change_lists_no_terminal_file(self):
        alpha = self.seed("alpha")
        self.work().transition(alpha["id"], expected_rev=1, status="doing", actor="worker")
        for index in range(3):
            item = self.seed(f"closed-{index}")
            self.work().transition(item["id"], expected_rev=1, status="dropped",
                                   actor="worker", reason="Unneeded")
        work_current_view.active(self.work())
        listed = []
        names = work_current_view._names

        def listing(work):
            listed.append(work)
            return names(work)

        with patch.object(work_current_view, "_names", listing):
            self.work().transition(alpha["id"], expected_rev=2, status="blocked",
                                   actor="worker", wait={"kind": "code_change"})
            self.assertEqual(list(work_current_view.active(self.work())), [alpha["id"]])
        self.assertEqual(listed, [])

    def test_an_empty_history_has_an_empty_view(self):
        self.assertEqual(work_current_view.rows(self.work()), {})
        self.assertEqual(self.stored(), {"schema": work_current_view.SCHEMA, "position": 0, "head_id": None,
                                         "terminal_digest": digest(canonical([])),
                                         "terminal_seq": 0, "items": {},
                                         "digest": self.stored()["digest"]})
        self.assertEqual(work_current_view.rows(self.work()), {})
