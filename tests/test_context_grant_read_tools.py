"""Grant-checked reads use the authenticated Context."""
import unittest
from unittest.mock import Mock, patch

from mizu.context_grant_read_tools import ContextGrantReadToolsMixin
from mizu.errors import Denied
from mizu.runtime import Context

from mizu_development import work_protocol, work_tools

OWNER = "mizu.context_grant_read_tools"


def _context():
    context = Mock()
    context.role.name = "worker"
    context.role.capabilities = ("work_items_read", "work_order", "report")
    return context


class ContextGrantReadToolsTests(unittest.TestCase):
    def test_dispatch_handlers(self):
        self.assertIs(Context._DISPATCH["report_read"], ContextGrantReadToolsMixin._op_report_read)
        self.assertEqual(work_tools.HANDLERS.keys(), work_protocol.TOOLS.keys())
        for key, handler in work_tools.HANDLERS.items():
            self.assertIs(Context._DISPATCH[key], handler)

    def test_each_handler_refuses_without_its_grant(self):
        for key, owner, message in (
                ("work_order_read", work_tools.__name__, "Work-order read requires the work_order grant"),
                ("report_read", OWNER, "Report read requires the report grant")):
            with self.subTest(op=key):
                context = _context()
                with patch(f"{owner}.operation_allowed", return_value=False) as allowed, \
                        patch(f"{OWNER}._previous_report") as previous, \
                        patch("mizu.work_order.projection_for") as order:
                    with self.assertRaisesRegex(Denied, message):
                        Context._DISPATCH[key](context, {})
                allowed.assert_called_once_with(key, context.role.capabilities)
                order.assert_not_called()
                previous.assert_not_called()

    def test_work_order_read_reaches_its_owner_with_trusted_context(self):
        from support import default_config_tree
        from mizu.config import load
        context = _context()
        context.config = context.project.config = load(default_config_tree() / "config.toml")
        context.project.work_items.queues = context.config.queues
        with patch.object(work_tools, "operation_allowed", return_value=True) as allowed, \
                patch("mizu.work_order.projection_for",
                      return_value={"status": "absent"}) as order:
            result = Context._DISPATCH["work_order_read"](context, {})
        allowed.assert_called_once_with("work_order_read", context.role.capabilities)
        order.assert_called_once_with(context)
        self.assertEqual(result, {"status": "absent"})

    def test_report_read_reaches_its_owner_with_trusted_project(self):
        from support import default_config_tree
        from mizu.config import load
        context = _context()
        context.config = context.project.config = load(default_config_tree() / "config.toml")
        context.project.work_items.queues = context.config.queues
        with patch(f"{OWNER}.operation_allowed", return_value=True) as allowed, \
                patch(f"{OWNER}._previous_report",
                      return_value={"body": "prior"}) as previous:
            result = Context._DISPATCH["report_read"](context, {})
        allowed.assert_called_once_with("report_read", context.role.capabilities)
        previous.assert_called_once_with(context.project)
        self.assertEqual(result, {"previous_report": {"body": "prior"}})

if __name__ == "__main__":
    raise SystemExit(unittest.main())
