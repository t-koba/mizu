"""Context wall-deadline and drain-refusal behavior."""
import time

from support import Fixture

from mizu.errors import DeadlineWrapUp


class ContextLifecycleTests(Fixture):
    def test_wall_deadline_and_drain_refusal_still_work(self):
        ctx = self.context()
        ctx.deadline = time.monotonic() - 1
        self.assertTrue(ctx.wall_expired())
        ctx.deadline = time.monotonic() + 60
        self.assertFalse(ctx.wall_expired())
        with self.assertRaises(DeadlineWrapUp):
            ctx.drain_refusal("drain bound reached")
