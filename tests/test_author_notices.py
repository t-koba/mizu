"""Private author routing on top of ordinary queue delivery and retention."""
import datetime as dt
from unittest.mock import patch

from support import Fixture
from mizu.config import load
from mizu.errors import ConfigError, Denied
from mizu_development import author_notices


class AuthorNotices(Fixture):
    author_roles = ("worker",)

    def test_configuration_requires_private_viable_delivery(self):
        text = self.file.read_text()
        prefix, queue = text.split("[queues.author_worker]")
        for old, new in (('read = ["role:worker"]', 'read = ["role:*"]'),
                         ('write = ["host"]', 'write = ["host", "operator"]'),
                         ('wake = ["role:worker"]', 'wake = []'),
                         ('max = 208', 'max = 200'), ('expire_unread = true', '')):
            with self.subTest(setting=old), self.assertRaises(ConfigError):
                self.file.write_text(prefix + "[queues.author_worker]" + queue.replace(old, new))
                load(self.file)

    def test_unbound_self_and_unsubscribed_reviews_are_silent(self):
        source = {"id": "a" * 64, "author": "worker"}
        review = {"reviewed_snapshot": source["id"], "verdict": "approve",
                  "role": "reviewer", "run": "0" * 32}
        for changes in ({"role": "worker"}, {"run": "bad"}, {"reviewed_snapshot": "b" * 64}):
            author_notices.emit(self.project, source, {"id": "c" * 64, "review": {**review, **changes}})
        for role in (None, "reporter"):
            author_notices.emit(self.project, dict(source, author=role), {"id": "c" * 64, "review": review})
        self.assertEqual(self.author_notices(), [])
        with self.assertRaises(Denied):
            self.project.kernel_queues.read("author_worker", "role:reviewer")

    def test_terminal_retry_after_body_expiry_uses_original_operation(self):
        source = {"id": "a" * 64, "author": "worker"}
        args = self.project, source, "ci_failed", "c" * 64
        author_notices.emit_snapshot_fact(*args, publication_id="b" * 64)
        store = self.project.kernel_queues
        stamp = dt.datetime.now(dt.timezone.utc) + dt.timedelta(days=8)
        with patch("mizu.kernel.queues.clock", return_value=stamp.isoformat()):
            author_notices.emit_snapshot_fact(self.project, source, "published", "d" * 64)
            self.assertEqual([row["kind"] for row in self.author_notices()], ["published"])
            author_notices.emit_snapshot_fact(*args, publication_id="b" * 64)
            self.assertEqual(store.read("author_worker", "role:worker")["head"], 2)
