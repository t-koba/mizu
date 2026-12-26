"""Publication proof paths shared within one retention audit."""
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from mizu_development import publication_retention
from mizu_development import ci_ancestry
from mizu.errors import Denied
from mizu.snapshot import Snapshots


class SharedRetentionTests(unittest.TestCase):
    def setUp(self):
        self.ids = [f'{i:064x}' for i in range(1024)]
        self.manifests = {
            sid: dict(id=sid, code_digest=sid, ancestry=dict(depth=i, up=self.ids[max(0, i-1):i]))
            for i, sid in enumerate(self.ids)}
        snapshots = Snapshots.__new__(Snapshots)
        snapshots.history_index = 4
        self.project = SimpleNamespace(snapshots=snapshots, root=None,
                                       config=SimpleNamespace(publication_evidence=None))

    def audit(self, pairs):
        receipts = [dict(snapshot_id=s, code_digest=s, publication_id=s, branch='main') for s in pairs]
        with patch('mizu_development.publication.ReceiptKeyObservation') as observation:
            observation.return_value.retained_receipts.return_value = receipts
            return publication_retention.snapshot_roots(self.project, self.manifests, {}, pairs)[1]

    def test_overlapping_receipts_walk_each_forced_edge_once(self):
        pairs = {s: set(self.ids[:16]) for s in self.ids[-16:]}
        with patch.object(ci_ancestry, '_jump', wraps=ci_ancestry._jump) as jump:
            self.assertEqual(self.audit(pairs), set(self.ids))
            self.assertLess(jump.call_count, len(self.ids))

    def test_shared_run_must_continue_to_older_anchor(self):
        ids = self.ids
        pairs = {ids[100]: {ids[50]}, ids[90]: {ids[1]}}
        self.assertEqual(self.audit(pairs), set(ids[1:101]))
        self.manifests[ids[40]]['ancestry']['depth'] += 1
        with self.assertRaisesRegex(Denied, 'lift depth mismatch'):
            self.audit(pairs)

    def test_window_entry_selects_anchor_specific_lifts(self):
        ids = self.ids
        for i in range(1, 17):
            self.manifests[ids[i]]['ancestry']['up'] = [ids[i - (1 << b)] for b in range(i.bit_length())]
        pairs = {ids[100]: {ids[0]}, ids[90]: {ids[1]}}
        expected = set(ids[16:101]) | {ids[i] for i in (0, 8, 1, 9, 13, 15)}
        self.assertEqual(self.audit(pairs), expected)
        del self.manifests[ids[13]]
        with self.assertRaisesRegex(Denied, 'Missing publication ancestry'):
            self.audit(pairs)
