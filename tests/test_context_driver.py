"""Context driver capability and cancellation behavior."""
from support import Fixture


class ContextDriverTests(Fixture):
    def test_driver_capabilities_still_gated_by_seal_only(self):
        ctx = self.context()
        ctx.role = self.config.roles["worker"]
        self.assertIn("finish", ctx.driver_capabilities)
        ctx.checkpoint_seal_only = True
        self.assertEqual(ctx.driver_capabilities, ("finish",))

    def test_cancellation_state_is_unchanged(self):
        ctx = self.context()
        self.assertFalse(ctx.tools_cancelled())
        self.assertFalse(ctx.cancelled())
        ctx.operations_stopped.set()
        self.assertTrue(ctx.tools_cancelled())
