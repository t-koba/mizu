"""Stage-3 evidence: the store audit is an index/source check with no queue counterpart.

The audit holds the record lock, replays every chain, compares the files with
the derived index, reports counts and divergence, and writes nothing unless a
requested repair rebuilds the index. The queue is history-only: it has no
current-state index to compare or repair. Divergence detection itself is covered
by the conversion gate's index-omission test; this pins the clean report's
no-write contract and the queue's missing audit surface.
"""
import unittest

import support  # noqa: F401  (puts src on the path)
from support import DevelopmentWorkFixture


class WorkAuditParityTests(DevelopmentWorkFixture):
    def test_store_audit_is_index_bound_and_writes_nothing(self):
        store = self.project.work_items
        alpha = store.create(actor="worker", idempotency_key="audit-alpha",
                             title="Alpha")["record"]["work_item"]
        store.create(actor="worker", idempotency_key="audit-beta", title="Beta")
        store.transition(alpha["id"], expected_rev=1, status="doing", actor="worker")

        def contents():
            # Locks are coordination artifacts, not audit state.
            return {path.relative_to(self.project.root).as_posix(): path.read_bytes()
                    for path in self.project.root.rglob("*")
                    if path.is_file() and path.relative_to(self.project.root).parts[0] != "locks"}

        before = contents()
        report = store.audit()
        self.assertEqual(contents(), before)
        self.assertEqual(report["items"], 2)
        self.assertEqual(report["index"], "complete")
        self.assertIs(report["consistent"], True)
        self.assertIs(report["repaired"], False)
        self.assertEqual((report["corrupt"], report["corrupt_count"]), ([], 0))
        self.assertEqual((report["divergent"], report["divergent_count"]), ([], 0))

        # The queue is a validated history, not a current-state index.
        self.assertFalse(hasattr(self.project.kernel_queues, "audit"))
        self.assertFalse(hasattr(self.project.kernel_queues, "current_items"))


if __name__ == "__main__":
    unittest.main()
