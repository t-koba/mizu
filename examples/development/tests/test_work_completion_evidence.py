"""Completion evidence bounds and replay under deployment-declared policies."""
import hashlib
import sys
from pathlib import Path
import unittest
from unittest.mock import patch

DEVELOPMENT = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(DEVELOPMENT.parents[1] / "tests"), str(DEVELOPMENT), *sys.path]):
    from support import select_work_config
    from mizu_development.work_records import ConversionError, canonical, chain_body, declaration
    from mizu_development import work_action
    from mizu_development import work_replay, work_view


def proof_body(bundle, *, status="done"):
    payload = canonical(bundle)
    return {"status": status, "proof": hashlib.sha256(payload).hexdigest(),
            "proof_bundle": payload.decode("utf-8")}


class CompletionBundleTests(unittest.TestCase):
    def setUp(self):
        select_work_config(self)

    def test_unbound_proof_replays_immutable_facts_not_action_rules(self):
        sid, code, rid = "a" * 64, "b" * 64, "c" * 64
        embedded = dict(code_digest=code, passed=False, detail=[True])
        fact = dict(id=sid, code_digest=code, verification=embedded)
        scope = {"ci": {"snapshot_id": sid}}
        receipt = dict(schema=2, passed=True, code_digest=code, scope=scope)
        bundle = dict(delivery_schema=1, delivery=None, completion_rule=None,
                      completion_policy="retired", completion_evidence={"old": 1},
                      delivered_tree=code, verification=embedded)

        def check(proof):
            body = dict(proof_body(proof), snapshot=sid, delivery_schema=1, delivery="null\n")
            work_action.check_done(body, {sid: fact}.get, {rid: receipt}.get)

        check(bundle)
        retained = dict(source="retained_acceptance", passed=True, receipt_id=rid, code_digest=code)
        accepted = dict(bundle, verification=retained, verification_scope=hashlib.sha256(canonical(scope)).hexdigest())
        check(accepted)
        for bad in (dict(bundle, extra=True), dict(bundle, verification_scope=None),
                    {k: v for k, v in bundle.items() if k != "delivery_schema"},
                    dict(bundle, verification=dict(embedded, detail=[1])), dict(bundle, delivered_tree=sid),
                    dict(accepted, verification_scope=sid), dict(accepted, verification=dict(retained, passed=False)),
                    dict(accepted, verification=dict(retained, extra=True)),
                    dict(accepted, verification=dict(retained, receipt_id=sid))):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                check(bad)
        scope["ci"]["snapshot_id"] = code
        with self.assertRaises(ValueError):
            check(dict(accepted, verification_scope=hashlib.sha256(canonical(scope)).hexdigest()))

    def test_replay_rejects_malformed_policy_and_evidence(self):
        schema = declaration()
        deep = None
        for _ in range(33):
            deep = [deep]
        cases = [({}, "Done requires completion"),
                 ({"completion_policy": "custom_label",
                   "completion_evidence": {"ok": deep}}, "finite JSON"),
                 ({"completion_policy": "Bad-Label!"}, "Invalid completion_policy")]
        for policy in (None, "", "unknown policy!", []):
            cases.append(({"completion_policy": policy}, "Invalid completion_policy|Done requires"))
        for bundle, error in cases:
            with self.subTest(bundle=bundle), self.assertRaisesRegex(ConversionError, error):
                work_replay.checked_completion_bundle(proof_body(bundle))
            for kind in ("transition", "completion"):
                record = {"title": "Work", "status": "done", **bundle}
                with self.subTest(bundle=bundle, kind=kind), self.assertRaisesRegex(ConversionError, error):
                    chain_body(record, "wi_" + "a" * 32, 2, kind, schema)

    def test_non_done_with_completion_fields_refused_and_done_without_bundle_refused(self):
        bundle = {"completion_policy": "custom_label"}
        with self.assertRaisesRegex(ConversionError, "Only done"):
            work_replay.checked_completion_bundle(proof_body(bundle, status="open"))
        with self.assertRaisesRegex(ConversionError, "no digest-bound proof bundle"):
            work_replay.checked_completion_bundle({"status": "done"})


if __name__ == "__main__":
    unittest.main()
