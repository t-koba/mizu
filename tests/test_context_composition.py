"""Keep Context dispatch ownership coherent across its extracted tool mixins."""
import unittest

from mizu.context_check_tools import ContextCheckToolsMixin
from mizu.context_evidence import ContextEvidenceMixin
from mizu.context_grant_read_tools import ContextGrantReadToolsMixin
from mizu.context_host_tools import ContextHostToolsMixin
from mizu.context_join_tools import ContextJoinToolsMixin
from mizu.context_kernel_tools import ContextKernelToolsMixin
from mizu.context_read_tools import ContextReadToolsMixin
from mizu.context_role_tools import ContextRoleToolsMixin
from mizu.context_vcs_dispose_tools import ContextVcsDisposeMixin
from mizu.context_vcs_publish_tools import ContextVcsPublishMixin
from mizu.context_vcs_read_tools import ContextVcsReadToolsMixin
from mizu.context_vcs_request_tools import ContextVcsRequestToolsMixin
from mizu.context_vcs_retire_tools import ContextVcsRetireMixin
from mizu.context_web_tools import ContextWebToolsMixin
from mizu.runtime import Context
from mizu.unit_finish import ContextFinishMixin


_OWNERS = (
    (ContextKernelToolsMixin, (
        "queue_write", "queue_read", "queue_query",
        "message_read", "message_refs", "queue_remove",
    )),
    (ContextEvidenceMixin, ("command_evidence_read", "experiment_evidence_read")),
    (ContextWebToolsMixin, ("fetch", "probe", "search", "feed_updates")),
    (ContextCheckToolsMixin, ("check_job", "verify")),
    (ContextReadToolsMixin, (
        "result_read", "input_history_list", "input_history_read",
        "diff", "files", "exec", "experiment",
    )),
    (ContextRoleToolsMixin, ("research_read", "research", "materialize")),
    (ContextJoinToolsMixin, ("consult", "delegate", "delegate_join")),
    (ContextVcsRetireMixin, ("vcs_retire",)),
    (ContextVcsDisposeMixin, ("vcs_dispose",)),
    (ContextVcsRequestToolsMixin, ("vcs_request",)),
    (ContextHostToolsMixin, ("sync", "report")),
    (ContextGrantReadToolsMixin, ("snapshot_note_read", "report_read")),
    (ContextVcsReadToolsMixin, ("vcs_read",)),
    (ContextVcsPublishMixin, ("vcs_publish",)),
    (ContextFinishMixin, ("finish",)),
)


class ContextCompositionTests(unittest.TestCase):
    def test_dispatch_entries_are_owned_by_their_mixins(self):
        for owner, keys in _OWNERS:
            with self.subTest(owner=owner.__name__):
                self.assertTrue(issubclass(Context, owner))
                for key in keys:
                    with self.subTest(key=key):
                        method = getattr(owner, "_op_" + key)
                        self.assertIs(getattr(Context, "_op_" + key), method)
                        self.assertEqual(method.__module__, owner.__module__)
                        self.assertIs(Context._DISPATCH[key], method)


if __name__ == "__main__":
    raise SystemExit(unittest.main())
