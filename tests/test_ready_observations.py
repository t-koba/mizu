"""Ready-set declarations share the work-history consumer namespace."""
from support import Fixture
from mizu.config import load
from mizu.errors import ConfigError


class ReadySubscriptionConfigTests(Fixture):
    def test_refuses_invalid_or_ambiguous_subscriptions(self):
        text = self.file.read_text()
        start = text.index('[queue_consumers.observer_ready]')
        end = text.index('[queues.worker_resolutions]')
        decl = text[start:end]
        for bad in (decl.replace('["ready_set"]', '["publication_ci"]'),
                    decl.replace('work_history', 'work'), decl + 'command = "run"\n',
                    decl.replace('observer_ready', 'notices'),
                    decl + decl.replace('observer_ready', 'extra'),
                    *(decl.replace('["searcher", "reviewer"]', roles)
                      for roles in ('[]', '"reviewer"', '[1]', '["missing"]', '["reviewer", "reviewer"]'))):
            with self.subTest(bad=bad), self.assertRaisesRegex(ConfigError, 'queue_consumers'):
                self.file.write_text(text[:start] + bad + text[end:])
                load(self.file)
