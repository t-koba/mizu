"""Opt-in independent delayed delivery: no head-of-line blocking.

FIFO stays the default; a queue with ``independent_delivery = true``
delivers each delayed message on its own time across pending/opening,
reads, due and next_delivery, without exposing future bodies early.
"""
import tempfile
import tomllib
import unittest
from pathlib import Path
from unittest.mock import patch

import support  # noqa: F401 (puts src on the path)
from mizu.errors import ConfigError
from mizu.fs import canonical, digest
from mizu.kernel import QueueStore, parse_queues

NOW = "2026-01-01T00:00:00+00:00"
SOONER = "2026-01-02T00:00:00+00:00"
LATER = "2026-01-03T00:00:00+00:00"
EVEN_LATER = "2026-01-04T00:00:00+00:00"
BODY = {"title": "hello"}

DECLS = tomllib.loads("""
[queues.fifo]
write = ["role:*", "host", "operator"]
read = ["role:alpha"]
wake = ["role:alpha"]
[queues.fifo.schema]
title = {type = "string", max = 40, required = true}

[queues.indep]
write = ["role:*", "host", "operator"]
read = ["role:alpha"]
wake = ["role:alpha"]
independent_delivery = true
remove = ["operator"]
[queues.indep.schema]
title = {type = "string", max = 40, required = true}
""")["queues"]


class IndependentDelivery(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.store = QueueStore(self.root, parse_queues(DECLS))

    def test_declaration_defaults_and_validation(self):
        queues = parse_queues(DECLS)
        self.assertFalse(queues["fifo"].independent_delivery)
        self.assertTrue(queues["indep"].independent_delivery)
        base = '[queues.q]\nwrite = ["role:alpha"]\nread = ["role:alpha"]\n'
        for bad in ('independent_delivery = "yes"\n', 'independent_delivery = 1\n'):
            with self.assertRaises(ConfigError):
                parse_queues(tomllib.loads(base + bad)["queues"])

    def test_fifo_blocks_but_independent_skips(self):
        # Earlier future (LATER) blocks a later due message under FIFO only.
        for name in ("fifo", "indep"):
            self.store.append(name, BODY, "operator", now=NOW, deliver_at=LATER)
            self.store.append(name, BODY, "operator", now=NOW)
        fifo_page = self.store.read("fifo", "role:alpha", now=NOW, unit="u")
        self.assertEqual(fifo_page["messages"], [])
        self.assertTrue(fifo_page["delayed"])
        self.assertTrue(self.store.pending("fifo", "role:alpha", now=NOW)["count"] == 0)
        self.assertFalse(self.store.due("fifo", "role:alpha", now=NOW))

        pending = self.store.pending("indep", "role:alpha", now=NOW)
        self.assertEqual(pending["count"], 1)
        self.assertEqual([m["seq"] for m in pending["messages"]], [2])
        self.assertTrue(self.store.due("indep", "role:alpha", now=NOW))
        page = self.store.read("indep", "role:alpha", now=NOW, unit="u")
        self.assertEqual([m["seq"] for m in page["messages"]], [2])
        self.assertFalse(page["delayed"])
        # The skipped future is neither delivered nor exposed.
        self.assertFalse(self.store.delivered("indep", 1, "role:alpha"))
        self.assertTrue(self.store.delivered("indep", 2, "role:alpha"))
        # Later it becomes due and is still delivered exactly once.
        later = self.store.read("indep", "role:alpha", now=LATER, unit="u")
        self.assertEqual([m["seq"] for m in later["messages"]], [1])

    def test_threshold_preserves_an_earlier_delayed_message_deadline(self):
        import datetime as dt
        store = self.store
        store.append("indep", BODY, "operator", now=NOW, deliver_at=LATER)
        for _ in range(3):
            store.append("indep", BODY, "operator", now=SOONER)
        deadlines = []
        self.assertEqual(store.pending_threshold("indep", "role:alpha", 2, now=SOONER,
                                                 deadlines=deadlines), (2, SOONER))
        self.assertEqual(deadlines, [dt.datetime.fromisoformat(LATER).timestamp()])
        self.assertEqual(store.pending_threshold("indep", "role:alpha", 2, now=LATER), (2, NOW))
        self.assertEqual(store.pending("indep", "role:alpha", now=LATER)["count"], 4)

    def test_next_delivery_min_vs_head_of_line(self):
        # Out-of-order deadlines: earlier row is later in time.
        self.store.append("fifo", BODY, "operator", now=NOW, deliver_at=LATER)
        self.store.append("fifo", BODY, "operator", now=NOW, deliver_at=SOONER)
        self.store.append("indep", BODY, "operator", now=NOW, deliver_at=LATER)
        self.store.append("indep", BODY, "operator", now=NOW, deliver_at=SOONER)
        from mizu.kernel.queues import _instant
        self.assertEqual(self.store.next_delivery("fifo", "role:alpha", now=NOW),
                         _instant(LATER, "deliver_at"))
        self.assertEqual(self.store.next_delivery("indep", "role:alpha", now=NOW),
                         _instant(SOONER, "deliver_at"))

    def test_cursor_keeps_history_semantics_and_no_early_body(self):
        self.store.append("indep", BODY, "operator", now=NOW, deliver_at=LATER)
        self.store.append("indep", BODY, "operator", now=NOW)
        # Explicit cursor pages history: the future head still gates, with no body.
        blocked = self.store.read("indep", "role:alpha", now=NOW, cursor=0)
        self.assertEqual(blocked["messages"], [])
        self.assertTrue(blocked["delayed"])
        # Consuming read skips the future, then a reopened store (recovery/
        # parking: new handle, same root) sees the same state.
        page = self.store.read("indep", "role:alpha", now=NOW, unit="u")
        self.assertEqual([m["seq"] for m in page["messages"]], [2])
        reopened = QueueStore(self.root, parse_queues(DECLS))
        self.assertEqual(reopened.pending("indep", "role:alpha", now=NOW)["count"], 0)
        self.assertEqual(reopened.pending("indep", "role:alpha", now=LATER)["count"], 1)
        self.assertTrue(reopened.due("indep", "role:alpha", now=LATER))
        late = reopened.read("indep", "role:alpha", now=LATER, unit="v")
        self.assertEqual([m["seq"] for m in late["messages"]], [1])
        self.assertFalse(reopened.due("indep", "role:alpha", now=EVEN_LATER))

    def test_worker_reminders_example_declaration(self):
        example = Path(__file__).resolve().parents[1] / "examples" / "development" / "queues.toml"
        queues = parse_queues(tomllib.loads(example.read_text(encoding="utf-8"))["queues"])
        decl = queues["worker_reminders"]
        self.assertEqual(decl.write, ("role:worker", "host"))
        self.assertEqual(decl.read, ("role:worker",))
        self.assertEqual(decl.wake, ("role:worker",))
        self.assertTrue(decl.generic_write)
        self.assertTrue(decl.independent_delivery)
        self.assertTrue(decl.fields["text"].required)
        self.assertEqual(decl.fields["text"].max, 2048)

    def test_shared_idle_prefix_and_clock_bounds(self):
        store, actor = self.store, "role:alpha"
        for _ in range(2):
            store.append("indep", BODY, "operator", now=NOW, deliver_at=EVEN_LATER)
        self.assertFalse(store.due("indep", actor, now=NOW))
        with patch.object(store, "_message", wraps=store._message) as reads:
            self.assertEqual(store.next_delivery("indep", actor, now=NOW).isoformat(), EVEN_LATER)
            self.assertEqual(reads.call_count, 1)
            store.append("indep", BODY, "operator", now=NOW, deliver_at=LATER)
            reads.reset_mock()
            self.assertEqual(store.next_delivery("indep", actor, now=NOW).isoformat(), LATER)
            self.assertEqual(reads.call_count, 2)  # old minimum plus append
            reads.reset_mock()
            self.assertFalse(store.due("indep", actor, now=SOONER))
            reads.assert_called_once_with("indep", 3)
            reads.reset_mock()
            self.assertFalse(store.due("indep", actor, now=NOW))
            self.assertEqual(reads.call_count, 3)  # rollback
        self.assertEqual(store.next_delivery("indep", actor, now=LATER).isoformat(), EVEN_LATER)
        self.assertTrue(store.due("indep", actor, now=LATER))

    def test_idle_minimum_retired_by_another_store(self):
        other = QueueStore(self.root, parse_queues(DECLS))
        messages = [other.append("indep", BODY, "operator", now=NOW, deliver_at=at)
                    for at in (SOONER, LATER, EVEN_LATER)]
        self.assertFalse(self.store.due("indep", "role:alpha", now=NOW))
        other.record_delivery("indep", 1, "role:alpha", "u", now=SOONER)
        self.assertEqual(self.store.next_delivery("indep", "role:alpha", now=NOW).isoformat(), LATER)
        other.remove(messages[1]["id"], "operator", now=NOW)
        self.assertEqual(self.store.next_delivery("indep", "role:alpha", now=NOW).isoformat(),
                         EVEN_LATER)

    def test_notice_in_appended_suffix_only_suppresses_its_own_wake(self):
        store, actor = self.store, "role:alpha"
        store.append("indep", BODY, "operator", now=NOW, deliver_at=LATER)
        self.assertFalse(store.due("indep", actor, now=NOW))
        stub = store.append("indep", BODY, "operator", now=NOW)
        store.record_prompt_notice("indep", 2, actor, "u", now=NOW, id=stub["id"],
                                   body_digest=digest(canonical(BODY)),
                                   refs_digest=digest(canonical([])))
        store.append("indep", BODY, "operator", now=NOW)
        self.assertTrue(store.due("indep", actor, now=NOW))
        store.record_delivery("indep", 3, actor, "u", now=NOW)
        self.assertFalse(store.due("indep", actor, now=NOW))
        store._notice_path("indep", 2, actor).unlink()
        self.assertTrue(store.due("indep", actor, now=NOW))


if __name__ == "__main__":
    unittest.main()
