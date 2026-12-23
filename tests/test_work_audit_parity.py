"""The store audit validates the work history and writes nothing.

It replays every chain in the strictest mode, reports corruption counts, and
writes nothing unless a requested repair discards the derived view. The
history queue is the authority and exposes no separate current-state index
surface of its own.
"""
import unittest

import support  # noqa: F401  (puts src on the path)
from support import DevelopmentWorkFixture


class WorkAuditParityTests(DevelopmentWorkFixture):
    def test_store_audit_is_history_bound_and_writes_nothing(self):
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
        self.assertEqual(report["index"], "history")
        self.assertIs(report["consistent"], True)
        self.assertIs(report["repaired"], False)
        self.assertEqual((report["corrupt"], report["corrupt_count"]), ([], 0))

        # The queue is the validated history and offers no index surface.
        self.assertFalse(hasattr(self.project.kernel_queues, "audit"))
        self.assertFalse(hasattr(self.project.kernel_queues, "current_items"))


if __name__ == "__main__":
    unittest.main()
