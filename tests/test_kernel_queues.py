"""Declared queues: credentials, schemas, delivery facts, refs, wakes and retention."""
import contextlib
import copy
import datetime as dt
import json
import random
import tempfile
import tomllib
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

import support  # noqa: F401  (puts src on the path)
from support import Fixture
from mizu.config import load
from mizu.errors import Busy, ConfigError, Denied
from mizu.fs import atomic_write, canonical, digest, mkdir
from mizu.kernel import QueueStore, parse_queues
from mizu.kernel import queues as queue_module
from mizu.kernel.queues import (MAX_REFS, MAX_RETENTION_SCAN, PAGE_DEFAULT, PAGE_MAX,
                                ExpectedReferenceUnavailable, _DELIVERY_UNIT_MAX, _instant)
from mizu.project import Project

DECLARATIONS = tomllib.loads('''
[queues.tasks]
write = ["role:*", "host", "operator"]
read = ["role:alpha", "role:beta"]
wake = ["role:alpha"]
retain_days = 1
[queues.tasks.schema]
title = {type = "string", max = 40, required = true}
count = {type = "integer", min = 0, max = 10}
flag = {type = "boolean"}
when = {type = "instant"}
digest = {type = "digest"}
target = {type = "id"}
principal = {type = "principal"}
tags = {type = "list", item = {type = "string", max = 8}, max_items = 3}
choice = {type = "string", values = ["one", "two"]}

[queues.notes]
write = ["role:alpha", "host"]
read = ["role:alpha", "operator"]
retain_days = 1

[queues.checks]
write = ["host"]
read = ["role:*", "operator", "host"]
wake = ["role:alpha"]

[queues.audit]
write = ["role:alpha"]
read = ["role:alpha"]
''')["queues"]

BODY = {"title": "hello"}
OLD = "2020-01-01T00:00:00+00:00"
NOW = "2026-01-01T00:00:00+00:00"
SOONER = "2026-01-02T00:00:00+00:00"
LATER = "2026-01-03T00:00:00+00:00"
EVEN_LATER = "2026-01-04T00:00:00+00:00"
EXAMPLE = Path(__file__).resolve().parents[1] / "examples" / "development" / "queues.toml"


def instant(days):
    return (dt.datetime.now(dt.timezone.utc) + dt.timedelta(days=days)).isoformat()


def seed_messages(root, queue, first, count, *, author, body, refs=()):
    """Commit an exact wide range of messages without per-append lock and fsync.

    The boundary tests below need one past PAGE_MAX delivered messages, a full
    MAX_REFS index and one past MAX_RETENTION_SCAN messages. Writing those same
    immutable files and derived indexes in bulk keeps the widths intact while
    avoiding hundreds of individually durable appends.
    """
    directory = root / "queues" / queue / "messages"
    mkdir(directory)
    entries = []
    ids = root / "queues" / "ids"
    mkdir(ids)
    for seq in range(first, first + count):
        message = {"queue": queue, "seq": seq, "id": f"{seq:032x}", "author": author,
                   "at": NOW, "deliver_at": None, "refs": list(refs), "body": body(seq)}
        (directory / f"{seq:020d}.json").write_bytes(canonical(message))
        atomic_write(ids / f"{seq:032x}.json", canonical({"queue": queue, "seq": seq}))
        if refs:
            entries.append({"id": message["id"], "queue": queue, "seq": seq})
    atomic_write(root / "queues" / queue / "head.json",
                 canonical({"seq": first + count - 1}))
    if refs:
        atomic_write(root / "queues" / "refs" / refs[0] / "to.json", canonical(entries))
    # Bulk seeds bypass per-append identity discovery; record the seeded high-water
    # as discovered so new appends are not held for already-known ids.
    try:
        heads = {}
        for child in (root / "queues").iterdir():
            head_path = child / "head.json"
            if child.is_dir() and not child.is_symlink() and head_path.exists():
                try:
                    heads[child.name] = __import__("json").loads(head_path.read_text())["seq"] + 1
                except Exception:
                    continue
        heads[queue] = first + count
        for name in list(heads):
            if name in ("ids", "ids-legacy", "refs", "retire-conflicts.d",
                        *queue_module._RETIRE_BUCKETS):
                del heads[name]
        atomic_write(root / "queues" / "identity-migration.json",
                     canonical({"at": NOW, "done": True, "scan": heads}))
    except Exception:
        pass


def retirement_bucket(root, phase=1):
    return root / "queues" / queue_module._RETIRE_BUCKETS[phase]


def seed_deliveries(root, queue, actor, count):
    """Commit one delivered run of exactly ``count`` messages for ``actor``."""
    name = actor.replace(":", "_")
    for seq in range(1, count + 1):
        path = root / "queues" / queue / "delivery" / f"{seq:020d}" / f"{name}.json"
        mkdir(path.parent)
        path.write_bytes(canonical({"unit": "test", "at": NOW}))
    atomic_write(root / "queues" / queue / "skip" / f"{name}.json",
                 canonical({"runs": [[1, count]], "gates": [], "until": None}))


def stable_retirement_entries(root, examined=None):
    """Make a restart see the same leading names without changing the batch code."""
    buckets = {root / "queues" / name
               for name in (*queue_module._RETIRE_BUCKETS, queue_module._LEGACY_RETIRE_BUCKET)}
    scandir = queue_module.os.scandir

    @contextlib.contextmanager
    def stable(path):
        with scandir(path) as entries:
            if Path(path) not in buckets:
                yield entries
                return
            ordered = sorted(entries, key=lambda entry: entry.name)

        def scan():
            for entry in ordered:
                if examined is not None:
                    examined.append(entry.name)
                yield entry

        yield scan()

    return patch.object(queue_module.os, "scandir", side_effect=stable)


class QueueDeclarations(unittest.TestCase):
    def test_example_and_parsed_shape(self):
        queues = parse_queues(DECLARATIONS)
        self.assertEqual(queues["tasks"].write, ("role:*", "host", "operator"))
        self.assertEqual(queues["tasks"].read, ("role:alpha", "role:beta"))
        self.assertEqual(queues["tasks"].wake, ("role:alpha",))
        self.assertEqual(queues["tasks"].replace, ("author",))
        self.assertEqual(queues["tasks"].remove, ())
        self.assertFalse(queues["tasks"].remove_wake)
        waking = parse_queues({**DECLARATIONS,
                               "tasks": {**DECLARATIONS["tasks"], "remove_wake": True}})
        self.assertTrue(waking["tasks"].remove_wake)
        declared = parse_queues({**DECLARATIONS,
                                 "tasks": {**DECLARATIONS["tasks"],
                                           "replace": ["author", "operator"],
                                           "remove": ["author", "role:*"]}})
        self.assertEqual(declared["tasks"].replace, ("author", "operator"))
        self.assertEqual(declared["tasks"].remove, ("author", "role:*"))
        empty = parse_queues({**DECLARATIONS,
                              "tasks": {**DECLARATIONS["tasks"],
                                        "replace": [], "remove": []}})
        self.assertEqual((empty["tasks"].replace, empty["tasks"].remove), ((), ()))
        self.assertEqual((queues["tasks"].retain_days, queues["checks"].retain_days), (1, 30))
        self.assertFalse(queues["checks"].expire_unread)
        self.assertEqual(queues["checks"].expire_with_ref_targets, ())
        expiring = parse_queues({**DECLARATIONS,
                                 "checks": {**DECLARATIONS["checks"], "expire_unread": True}})
        self.assertTrue(expiring["checks"].expire_unread)
        durable = parse_queues({"notes": {**DECLARATIONS["notes"], "retain_days": 0}})
        self.assertEqual((durable["notes"].retain_days,
                          durable["notes"].operation_retain_days), (0, 30))
        self.assertEqual(queues["tasks"].fields["choice"].values, ("one", "two"))
        self.assertEqual(queues["tasks"].fields["tags"].item.type, "string")
        self.assertEqual(queues["tasks"].fields["tags"].max_items, 3)
        example = parse_queues(tomllib.loads(EXAMPLE.read_text(encoding="utf-8"))["queues"])
        self.assertIn("proposals", example)
        self.assertTrue(example["proposals"].fields["title"].required)
        self.assertIn("work", example)
        # Questions are threads: answers refer to them and wake the asker, not a wake list.
        self.assertEqual(example["questions"].wake, ())
        self.assertNotIn("answers", example)
        self.assertIn("answer", example["questions"].fields)
        work = example["work"].fields
        self.assertTrue(work["kind"].required)
        self.assertEqual(work["kind"].values, ("item", "transition", "wait", "completion"))
        self.assertEqual(work["status"].values,
                         ("open", "doing", "blocked", "done", "dropped", "continued"))
        self.assertEqual(work["holder"].type, "principal")
        self.assertEqual(work["checks"].max_items, 64)
        policy = (EXAMPLE.parent / "policies" / "messages.md").read_text(encoding="utf-8")
        for kind in work["kind"].values:
            self.assertIn(kind, policy)
        self.assertIn("declared `rev` range is 1-256", policy)
        readme = (EXAMPLE.parent / "README.md").read_text(encoding="utf-8")
        self.assertIn("items, transitions, waits, completions and conversion seals", " ".join(readme.split()))

    def test_unknown_and_invalid_declarations_refuse(self):
        base = '[queues.q]\nwrite = ["role:alpha"]\nread = ["role:alpha"]\n'
        invalid = [
            'queues = 3',
            '[queues.Upper]\nwrite = ["host"]\nread = ["host"]\n',
            base + 'extra = 1\n',
            '[queues.q]\nwrite = ["alpha"]\nread = ["role:alpha"]\n',
            '[queues.q]\nwrite = ["role:Alpha"]\nread = ["role:alpha"]\n',
            '[queues.q]\nwrite = []\nread = ["role:alpha"]\n',
            '[queues.q]\nwrite = ["author"]\nread = ["role:alpha"]\n',
            base + 'replace = ["writer"]\n',
            base + 'remove = ["author", "author"]\n',
            base + 'replace = "operator"\n',
            base + 'remove = 3\n',
            base + 'wake = ["role:alpha"]\nremove_wake = "yes"\n',
            base + 'wake = ["role:alpha"]\nremove_wake = 1\n',
            base + 'remove_wake = true\n',
            base + 'wake = ["role:beta"]\n',
            base + 'wake = ["host"]\n',
            base + 'wake = ["role:*"]\n',
            '[queues.q]\nwrite = ["host"]\nread = ["role:*"]\nwake = ["role:*"]\n',
            base + 'retain_days = -1\n',
            base + 'retain_days = "3"\n',
            base + 'retain_days = true\n',
            base + 'expire_unread = "yes"\n',
            base + 'expire_unread = 1\n',
            base + 'retain_days = 0\nexpire_unread = true\n',
            base + 'retain_last = 1\nexpire_unread = true\n',
            base + 'expire_with_ref_targets = "q"\n',
            base + 'expire_with_ref_targets = ["missing"]\n',
            base + 'expire_with_ref_targets = ["q", "q"]\n',
            base + 'retain_days = 0\nexpire_with_ref_targets = ["q"]\n',
            base + 'retain_last = 1\nexpire_with_ref_targets = ["q"]\n',
            base + 'schema = 1\n',
            base + 'schema.title = {type = "string", bogus = 1}\n',
            base + 'schema.title = {type = "money"}\n',
            base + 'schema.title = {type = "string", min = 1}\n',
            base + 'schema.count = {type = "integer", values = ["1"]}\n',
            base + 'schema.title = {type = "string", max_items = 2}\n',
            base + 'schema.tags = {type = "list", item = {type = "string"}}\n',
            base + 'schema.tags = {type = "list", item = {type = "list", item = {type = "string"}, max_items = 2}, max_items = 2}\n',
            base + 'schema.tags = {type = "list", item = {type = "string"}, max_items = 0}\n',
            base + '"Bad field" = {type = "string"}\n',
        ]
        for text in invalid:
            with self.subTest(text=text[-60:]), self.assertRaises(ConfigError):
                parse_queues(tomllib.loads(text)["queues"])


class QueueStoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.queues = parse_queues(DECLARATIONS)
        self.store = QueueStore(self.root, self.queues)

    @staticmethod
    def deliver(store, queue, message, readers=("role:alpha", "operator"), *, now=NOW):
        """Give each concrete reader a delivery fact for one due message."""
        for reader in readers:
            store.record_delivery(queue, message["seq"], reader, "test", now=now)

    def test_snapshot_refs(self):
        self.assertEqual(self.queues["tasks"].snapshot_refs, ())
        for refs in ("digest", [1], ["unknown"], ["count"], ["title"], ["digest.id"],
                     ["title."], ["title.a.b"], ["digest", "digest"], ["digest?"],
                     ["title.?"], ["title.id??"], ["title.id", "title.id?"]):
            with self.subTest(refs=refs), self.assertRaises(ConfigError):
                parse_queues({"tasks": dict(DECLARATIONS["tasks"], snapshot_refs=refs)})
        store = QueueStore(self.root, parse_queues({
            "tasks": dict(DECLARATIONS["tasks"], snapshot_refs=["title.id"])}))
        for value in ("{", "[]", "{}", '{"id":0}', '{"id":"bad"}'):
            with self.subTest(value=value), self.assertRaises(Denied):
                store.append("tasks", {"title": value}, "host")

    def test_optional_snapshot_member(self):
        for receipts in ([], ["title.receipt"]):
            spec = dict(DECLARATIONS["tasks"], publication_refs=receipts)
            required = parse_queues({"tasks": dict(spec, snapshot_refs=["title.id"])})["tasks"]
            optional = parse_queues({"tasks": dict(spec, snapshot_refs=["title.id?"])})["tasks"]
            with self.subTest(receipts=receipts), self.assertRaises(Denied):
                list(required.reference_ids({"title": "{}"}))
            self.assertEqual(list(optional.reference_ids({"title": "{}"})), [])
            for value in ("[]", '{"id":null}', '{"id":"bad"}', '{"x":1,"x":2}'):
                with self.subTest(value=value), self.assertRaises(Denied):
                    list(optional.reference_ids({"title": value}))

    def test_publication_refs(self):
        for ref in ("unknown", "title.id?", "title.id.extra", "title=x:title.id", "bad=x:title.id", ":title.id"):
            with self.subTest(ref=ref), self.assertRaises(ConfigError):
                parse_queues({"tasks": dict(DECLARATIONS["tasks"], publication_refs=[ref])})
        store = QueueStore(self.root, parse_queues({
            "tasks": dict(DECLARATIONS["tasks"], publication_refs=["title.id"])}))
        for value in ("{", "[]", "null", '{"id":null}', '{"id":0}', '{"id":"bad"}', '{"x":1,"x":2}'):
            with self.subTest(value=value), self.assertRaises(Denied):
                store.append("tasks", {"title": value}, "host")

    def test_grants_and_bound_actor(self):
        made = self.store.append("tasks", BODY, "role:alpha")
        self.assertEqual(made["author"], "role:alpha")
        self.assertEqual(made["seq"], 1)
        self.assertEqual(set(made), {"queue", "seq", "id", "author", "at", "deliver_at",
                                     "refs", "body"})
        alien = copy.deepcopy(DECLARATIONS)
        alien["audit"]["schema"] = {"actor": {"type": "string"}}
        store = QueueStore(self.root / "bound", parse_queues(alien))
        bound = store.append("audit", {"actor": "role:beta"}, "role:alpha")
        self.assertEqual((bound["author"], bound["body"]["actor"]), ("role:alpha", "role:beta"))
        self.store.append("tasks", BODY, "role:gamma")  # role:* grants writing
        self.store.append("tasks", BODY, "operator")
        for queue, actor in (("notes", "role:beta"), ("checks", "role:beta"),
                             ("tasks", "role:*"), ("missing", "role:alpha")):
            with self.subTest(queue=queue, actor=actor), self.assertRaises(Denied):
                self.store.append(queue, BODY, actor)
        for queue, actor in (("tasks", "role:gamma"), ("notes", "role:beta"),
                             ("missing", "role:alpha")):
            with self.subTest(queue=queue, actor=actor), self.assertRaises(Denied):
                self.store.read(queue, actor)
        with self.assertRaises(TypeError):  # a role argument never exists on the API
            self.store.append("tasks", BODY, "role:alpha", role="role:beta")

    def test_supplied_ids_are_idempotent_and_conflicts_refuse(self):
        message_id = "ab" * 16
        first = self.store.append("tasks", BODY, "role:alpha", id=message_id)
        again = self.store.append("tasks", BODY, "role:alpha", id=message_id)
        self.assertEqual(first, again)
        self.assertEqual(self.store.read("tasks", "role:alpha")["head"], 1)
        for kwargs in ({"body": {"title": "other"}}, {"actor": "role:beta"},
                       {"queue": "notes"}, {"refs": [first["id"]]},
                       {"deliver_at": OLD}):
            args = {"queue": kwargs.pop("queue", "tasks"), "body": BODY,
                    "actor": "role:alpha", "id": message_id}
            args.update(kwargs)
            with self.subTest(kwargs=kwargs), self.assertRaises(Denied):
                self.store.append(**args)
        self.assertEqual(self.store.append("tasks", BODY, "role:alpha")["seq"], 2)
        with self.assertRaises(Denied):
            self.store.append("tasks", BODY, "role:alpha", id="not-an-id")
        with self.assertRaises(Denied):
            self.store.append("notes", {}, "role:alpha", id=message_id)

    def test_referrer_retry_after_target_removal_is_idempotent(self):
        raw = {**DECLARATIONS, "tasks": {**DECLARATIONS["tasks"], "remove": ["operator"]}}
        store = QueueStore(self.root, parse_queues(raw))
        target = store.append("tasks", BODY, "operator", id="ab" * 16, now=NOW)
        request = {"id": "cd" * 16, "refs": [target["id"]]}
        first = store.append("tasks", BODY, "role:alpha", now=NOW, **request)
        store.remove(target["id"], "operator", now=SOONER)

        with patch.object(queue_module, "atomic_write", wraps=queue_module.atomic_write) as write:
            self.assertEqual(store.append("tasks", BODY, "role:alpha", now=LATER, **request),
                             first)
        write.assert_not_called()

    @staticmethod
    def tail_options(target):
        queue, identifier = target["queue"], target["id"]
        return {"refs": [identifier], "_expected_tail": (queue, identifier),
                "_expected_ref": (queue, digest(canonical(target["body"])), digest(canonical(target["refs"])))}

    def test_expected_tail_refuses_new_append_and_exact_retry_after_successor(self):
        target = self.store.append("tasks", BODY, "role:beta")
        guard = self.tail_options(target)
        request = {"id": "cd" * 16, **guard}
        first = self.store.append("notes", {}, "role:alpha", **request)
        # A cross-queue referrer, including a legacy pointer, is not a successor.
        index = self.root / "queues" / "refs" / target["id"] / "to.json"
        atomic_write(index, canonical([{key: first[key] for key in ("id", "queue", "seq")}]))
        self.assertEqual(self.store.append("notes", {}, "role:alpha", **request), first)
        second = self.store.append("notes", {}, "role:alpha", **guard)
        self.assertEqual(second["seq"], 2)

        self.store.append("tasks", BODY, "role:alpha", refs=guard["refs"])
        wake = self.root / "wake" / "beta"
        wake.unlink()
        for kwargs in (request, guard):
            with self.subTest(identifier=kwargs.get("id")), self.assertRaises(ExpectedReferenceUnavailable):
                self.store.append("notes", {}, "role:alpha", **kwargs)
            self.assertFalse(wake.exists())
        history = self.store.read("notes", "role:alpha", cursor=0)
        self.assertEqual(history["head"], 2)
        self.assertEqual(history["messages"], [first, second])

    def test_expected_referrers_allow_exact_same_queue_archive_only(self):
        target = self.store.append("tasks", BODY, "role:beta")
        archive = self.store.append("tasks", {"title": "archive"}, "role:beta", refs=[target["id"]])
        self.store.append("notes", {}, "role:alpha", refs=[target["id"]])  # cross-queue referrer
        expected_ref = ("tasks", digest(canonical(target["body"])),
                        digest(canonical(target["refs"])))
        guard = {"id": "cd" * 16, "refs": [target["id"]], "_expected_ref": expected_ref,
                 "_expected_referrers": ("tasks", target["id"], (archive["id"],))}
        first = self.store.append("notes", {}, "role:alpha", **guard)
        self.assertEqual(first["refs"], [target["id"]])
        self.assertEqual(self.store.append("notes", {}, "role:alpha", **guard), first)

        self.store.append("tasks", BODY, "role:beta", refs=[target["id"]])
        with self.assertRaises(ExpectedReferenceUnavailable):
            self.store.append("notes", {}, "role:alpha", **guard)
        self.assertEqual(self.store.read("notes", "role:alpha")["head"], 2)

    def test_expected_referrers_reject_corrupt_pointer_slots(self):
        target = self.store.append("tasks", BODY, "role:beta")
        archive = self.store.append("tasks", {"title": "archive"}, "role:beta", refs=[target["id"]])
        index = self.root / "queues" / "refs" / target["id"] / "to.json"
        atomic_write(index, canonical([{"id": archive["id"], "queue": "tasks",
                                        "seq": archive["seq"] + 1, "author": "role:beta"}]))
        expected_ref = ("tasks", digest(canonical(target["body"])),
                        digest(canonical(target["refs"])))
        with self.assertRaisesRegex(Denied, "Conflicting reference pointer"):
            self.store.append("notes", {}, "role:alpha", refs=[target["id"]],
                              _expected_ref=expected_ref,
                              _expected_referrers=("tasks", target["id"], (archive["id"],)))

    def test_expected_referrers_reject_malformed_guards(self):
        target = self.store.append("tasks", BODY, "role:beta")
        expected_ref = ("tasks", digest(canonical(target["body"])),
                        digest(canonical(target["refs"])))
        base = {"refs": [target["id"]], "_expected_ref": expected_ref,
                "_expected_referrers": ("tasks", target["id"], ())}
        for guard in (
                {"_expected_referrers": ("tasks", target["id"], (target["id"],))},
                {"_expected_referrers": ("tasks", target["id"], ([],))},
                {"_expected_referrers": ("elsewhere", target["id"], ())},
                {"_expected_referrers": ("tasks", target["id"], ("ab" * 16,)),
                 "_expected_tail": ("tasks", target["id"])}):
            with self.subTest(guard=guard), self.assertRaises(Denied):
                self.store.append("notes", {}, "role:alpha", **{**base, **guard})

    def test_expected_tail_requires_one_exact_live_reference(self):
        raw = {**DECLARATIONS, "tasks": {**DECLARATIONS["tasks"], "remove": ["operator"]}}
        store = QueueStore(self.root, parse_queues(raw))
        target = store.append("tasks", BODY, "role:beta")
        guard = self.tail_options(target)
        for invalid in ({"refs": []}, {"refs": guard["refs"] * 2}, {"refs": ["ab" * 16]},
                        {"_expected_ref": None}, {"_expected_tail": ("audit", target["id"])}):
            with self.subTest(invalid=invalid), self.assertRaises(Denied):
                store.append("notes", {}, "role:alpha", **{**guard, **invalid})
        wrong_digest = ("tasks", "0" * 64, guard["_expected_ref"][2])
        with self.assertRaises(ExpectedReferenceUnavailable):
            store.append("notes", {}, "role:alpha", **{**guard, "_expected_ref": wrong_digest})
        store.remove(target["id"], "operator")
        with self.assertRaises(ExpectedReferenceUnavailable):
            store.append("notes", {}, "role:alpha", **guard)
        self.assertEqual(store.read("notes", "role:alpha")["head"], 0)

    def test_reference_guards_fail_closed_on_malformed_incoming_index(self):
        self.store.queues["tasks"] = replace(self.queues["tasks"], remove=("operator",))
        target = self.store.append("tasks", BODY, "role:beta")
        guard = self.tail_options(target)
        reply = self.store.append("notes", {}, "role:alpha", refs=guard["refs"])
        index = self.root / "queues" / "refs" / target["id"] / "to.json"
        pointer = {key: reply[key] for key in ("id", "queue", "seq", "author")}
        for entries in (None, [None], [{**pointer, "queue": None}], [{**pointer, "seq": True}],
                        [{**pointer, "author": None}], [pointer, pointer], [pointer, None],
                        [pointer] * (MAX_REFS + 1)):
            with self.subTest(entries=entries):
                atomic_write(index, canonical(entries))
                with self.assertRaises(Denied):
                    self.store.append("notes", {}, "role:alpha", **guard)
        self.assertEqual(self.store.read("notes", "role:alpha")["head"], 1)
        self.assertEqual(self.store.message(target["id"], "role:alpha"), target)

    def test_schema_validation_is_fail_closed(self):
        good = {"title": "ok", "count": 3, "flag": True, "when": instant(0),
                "digest": "a" * 64, "target": "b" * 32, "principal": "role:beta",
                "tags": ["a", "bb"], "choice": "one"}
        self.assertEqual(self.store.append("tasks", good, "role:alpha")["body"], good)
        bad = [
            {},
            {**good, "title": "x" * 41},
            {**good, "title": 3},
            {**good, "count": 11},
            {**good, "count": -1},
            {**good, "count": 1.5},
            {**good, "count": True},
            {**good, "flag": "true"},
            {**good, "when": "2020-01-01T00:00:00"},
            {**good, "digest": "A" * 64},
            {**good, "target": "b" * 64},
            {**good, "principal": "Alpha"},
            {**good, "tags": ["a", "b", "c", "d"]},
            {**good, "tags": [3]},
            {**good, "choice": "three"},
            {**good, "extra": 1},
        ]
        for body in bad:
            with self.subTest(body=str(body)[:60]), self.assertRaises(Denied):
                self.store.append("tasks", body, "role:alpha")
        for body in (None, [], "text", {1: "x"}):
            with self.subTest(body=body), self.assertRaises(Denied):
                self.store.append("notes", body, "role:alpha")
        with self.assertRaises(Denied):
            self.store.append("notes", {"large": "x" * (1024 * 1024 + 1)}, "role:alpha")

    def test_future_delivery_publishes_a_wake_hint(self):
        # A future delivery writes no role wake. The watched wake directory
        # must still change so a daemon caching its next deadline recomputes.
        before = (self.root / "wake").stat().st_mtime_ns if (self.root / "wake").exists() else None
        self.store.append("tasks", BODY, "role:alpha", deliver_at=instant(1))
        self.assertFalse((self.root / "wake" / "alpha").exists())
        self.assertTrue((self.root / "wake" / "delivery-pending").exists())
        after = (self.root / "wake").stat().st_mtime_ns
        self.assertNotEqual(after, before)

    def test_replacement_before_delivery_hands_over_only_the_new_version(self):
        old = self.store.append("tasks", {"title": "draft"}, "operator")
        new = self.store.append("tasks", {"title": "final"}, "operator", replaces=old["id"])
        self.assertEqual(new["replaces"], old["id"])
        self.assertEqual(self.store.pending("tasks", "role:alpha")["count"], 1)
        self.assertTrue(self.store.due("tasks", "role:alpha"))
        page = self.store.read("tasks", "role:alpha", unit="test")
        self.assertEqual([m["id"] for m in page["messages"]], [new["id"]])
        self.assertFalse(self.store.delivered("tasks", old["seq"], "role:alpha"))
        self.assertEqual(self.store.message(old["id"], "role:beta")["replaced_by"], new["id"])
        history = self.store.read("tasks", "role:beta", cursor=0)["messages"]
        self.assertEqual([m.get("replaced_by") for m in history], [new["id"], None])
        self.assertFalse(self.store.due("tasks", "role:alpha"))

    def test_replacement_after_delivery_reaches_the_reader_as_a_new_message(self):
        old = self.store.append("tasks", {"title": "draft"}, "operator")
        self.assertEqual(len(self.store.read("tasks", "role:alpha", unit="t")["messages"]), 1)
        new = self.store.append("tasks", {"title": "withdrawn"}, "operator", replaces=old["id"])
        self.assertTrue(self.store.due("tasks", "role:alpha"))
        page = self.store.read("tasks", "role:alpha", unit="t")
        self.assertEqual([m["id"] for m in page["messages"]], [new["id"]])

    def test_replaced_delayed_message_neither_wakes_nor_gates(self):
        old = self.store.append("tasks", BODY, "operator", deliver_at=instant(1))
        self.assertIsNotNone(self.store.next_delivery("tasks", "role:alpha"))
        new = self.store.append("tasks", BODY, "operator", replaces=old["id"])
        self.assertIsNone(self.store.next_delivery("tasks", "role:alpha"))
        page = self.store.read("tasks", "role:alpha")
        self.assertFalse(page["delayed"])
        self.assertEqual([m["id"] for m in page["messages"]], [new["id"]])

    def test_replacement_is_limited_to_the_authors_latest_version(self):
        old = self.store.append("tasks", BODY, "operator")
        note = self.store.append("notes", {}, "host")
        for actor, target, queue in (("role:beta", old["id"], "tasks"),
                                     ("operator", note["id"], "tasks"),
                                     ("operator", "cd" * 16, "tasks")):
            with self.subTest(actor=actor, target=target), self.assertRaises(Denied):
                self.store.append(queue, BODY, actor, replaces=target)
        with self.assertRaises(Denied):
            self.store.append("tasks", BODY, "operator", replaces="nope")
        second = self.store.append("tasks", BODY, "operator", replaces=old["id"])
        with self.assertRaises(Denied):
            self.store.append("tasks", BODY, "operator", replaces=old["id"])
        third = self.store.append("tasks", BODY, "operator", replaces=second["id"])
        self.assertEqual(self.store.message(second["id"], "role:alpha")["replaced_by"],
                         third["id"])
        message_id = "ef" * 16
        once = self.store.append("tasks", BODY, "operator", id=message_id, replaces=third["id"])
        self.assertEqual(self.store.append("tasks", BODY, "operator", id=message_id,
                                           replaces=third["id"]), once)
        with self.assertRaises(Denied):
            self.store.append("tasks", BODY, "operator", id=message_id)

    def test_replacement_before_delivery_does_not_block_age_retention(self):
        old = self.store.append("tasks", {"title": "draft"}, "operator", now=OLD)
        new = self.store.append("tasks", {"title": "final"}, "operator",
                                replaces=old["id"], now=OLD)
        for reader in ("role:alpha", "role:beta"):
            page = self.store.read("tasks", reader, now=NOW)
            self.assertEqual([m["id"] for m in page["messages"]], [new["id"]])
            self.assertFalse(self.store.delivered("tasks", old["seq"], reader))
        with self.store._locked():
            self.store._retain("tasks", parse_queues(DECLARATIONS)["tasks"],
                               _instant(NOW, "now"))
        bodies = sorted(p.name for p in (self.root / "queues" / "tasks" / "messages").glob("*.json"))
        self.assertEqual(bodies, [f"{new['seq']:020d}.json"])

    def test_replace_retry_after_target_removal_is_idempotent(self):
        old = self.store.append("notes", {}, "role:alpha", now=OLD)
        for reader in ("role:alpha", "operator"):
            self.store.record_delivery("notes", old["seq"], reader, "test", now=NOW)
        message_id = "da" * 16
        new = self.store.append("notes", {}, "role:alpha", id=message_id,
                                replaces=old["id"], now=OLD)
        with self.store._locked():
            self.store._retain("notes", parse_queues(DECLARATIONS)["notes"],
                               _instant(NOW, "now"))
        self.assertFalse((self.root / "queues" / "notes" / "messages"
                          / f"{old['seq']:020d}.json").exists())
        self.assertEqual(self.store.append("notes", {}, "role:alpha", id=message_id,
                                           replaces=old["id"], now=OLD), new)

    def test_removing_a_replaced_message_removes_its_replacement_fact(self):
        old = self.store.append("tasks", BODY, "operator")
        self.store.append("tasks", BODY, "operator", replaces=old["id"])
        fact = self.root / "queues" / "tasks" / "replaced" / f"{old['seq']:020d}.json"
        self.assertTrue(fact.exists())
        with self.store._locked():
            self.store._remove_message("tasks", old["seq"], self.store._message("tasks", old["seq"]))
        self.assertFalse(fact.exists())

    def test_delayed_delivery_and_wake_files(self):
        self.store.append("tasks", BODY, "role:alpha", deliver_at=instant(1))
        self.assertFalse((self.root / "wake" / "alpha").exists())
        blocked = self.store.read("tasks", "role:alpha")
        self.assertEqual(blocked["messages"], [])
        self.assertTrue(blocked["delayed"])
        self.store.append("tasks", BODY, "role:alpha", deliver_at=instant(-1))
        self.assertIn('"at"', (self.root / "wake" / "alpha").read_text(encoding="utf-8"))
        self.assertFalse((self.root / "wake" / "beta").exists())
        page = self.store.read("tasks", "role:alpha")
        self.assertEqual(page["messages"], [])  # head-of-line: first message is not due
        self.assertTrue(page["delayed"])
        self.store.append("checks", {"snapshot": "s"}, "host", deliver_at=instant(-1))
        self.assertTrue((self.root / "wake" / "alpha").exists())
        with self.assertRaises(Denied):
            self.store.append("tasks", BODY, "role:alpha", deliver_at="2020-01-01T00:00:00")

    def test_next_delivery_none_and_future_deadline(self):
        # Empty queue and a run of only undelayed messages have no deadline.
        self.assertIsNone(self.store.next_delivery("tasks", "role:alpha", now=NOW))
        self.store.append("tasks", BODY, "operator", now=NOW)
        self.store.append("tasks", BODY, "operator", now=NOW)
        self.assertIsNone(self.store.next_delivery("tasks", "role:alpha", now=NOW))
        # A future delayed message yields the same parsed aware datetime as _instant.
        self.store.append("tasks", BODY, "operator", now=NOW, deliver_at=SOONER)
        self.assertEqual(self.store.next_delivery("tasks", "role:alpha", now=NOW),
                         _instant(SOONER, "deliver_at"))

    def test_next_delivery_respects_head_of_line_and_delivery(self):
        store = QueueStore(self.root / "deadlines", parse_queues(DECLARATIONS))
        # The earlier delayed message (later deadline) masks the one behind it
        # with an earlier deadline: a due-scan cannot cross it.
        store.append("tasks", BODY, "operator", now=NOW, deliver_at=LATER)
        store.append("tasks", BODY, "operator", now=NOW, deliver_at=SOONER)
        self.assertEqual(store.next_delivery("tasks", "role:alpha", now=NOW),
                         _instant(LATER, "deliver_at"))
        # A delivered, due message is no longer awaiting delivery: the scan
        # reaches the next future wake-eligible deadline.
        advanced = QueueStore(self.root / "delivered-deadlines", parse_queues(DECLARATIONS))
        due = advanced.append("tasks", BODY, "operator", now=NOW, deliver_at=SOONER)
        advanced.record_delivery("tasks", due["seq"], "role:alpha", "read", now=LATER)
        advanced.append("tasks", BODY, "operator", now=LATER, deliver_at=EVEN_LATER)
        self.assertEqual(advanced.next_delivery("tasks", "role:alpha", now=LATER),
                         _instant(EVEN_LATER, "deliver_at"))
        # A future message that would not wake the actor yields no deadline.
        threads = QueueStore(self.root / "quiet-threads", parse_queues({"threads": {
            "write": ["role:*"], "read": ["role:*"]}}))
        threads.append("threads", {"q": "?"}, "role:alpha", now=NOW, deliver_at=LATER)
        self.assertIsNone(threads.next_delivery("threads", "role:alpha", now=NOW))
    def test_next_delivery_requires_read_grant(self):
        with self.assertRaises(Denied):
            self.store.next_delivery("notes", "role:beta", now=NOW)

    def test_own_immediate_message_does_not_wake_its_author(self):
        own = self.store.append("tasks", BODY, "role:alpha", now=NOW)
        self.assertFalse((self.root / "wake" / "alpha").exists())
        self.assertFalse(self.store.due("tasks", "role:alpha", now=NOW))
        # An immediate message credits its author with delivery: it is not
        # awaiting delivery but is still readable by paging explicit history.
        self.assertTrue(self.store.delivered("tasks", own["seq"], "role:alpha"))
        self.assertEqual(self.store.pending("tasks", "role:alpha", now=NOW)["count"], 0)
        self.assertEqual([m["id"] for m in self.store.read("tasks", "role:alpha",
                                                          cursor=0, now=NOW)["messages"]],
                         [own["id"]])
        self.store.append("tasks", BODY, "role:beta", now=NOW)
        self.assertTrue((self.root / "wake" / "alpha").exists())
        self.assertTrue(self.store.due("tasks", "role:alpha", now=NOW))
    def test_own_delayed_message_wakes_its_author_when_due(self):
        self.store.append("tasks", BODY, "role:alpha", deliver_at=instant(-1))
        self.assertTrue((self.root / "wake" / "alpha").exists())
        self.assertTrue(self.store.due("tasks", "role:alpha"))

    def test_a_message_wakes_a_reader_once(self):
        message = self.store.append("tasks", BODY, "operator", now=NOW)
        self.assertTrue(self.store.due("tasks", "role:alpha", now=NOW))
        through = self.store.pending("tasks", "role:alpha", now=NOW)["through"]
        self.assertEqual(through, message["seq"])
        self.store.record_delivery("tasks", through, "role:alpha", "read", now=NOW)
        self.assertFalse(self.store.due("tasks", "role:alpha", now=NOW))
        self.assertEqual(self.store.pending("tasks", "role:alpha", now=NOW)["count"], 0)
        # The first fact wins; a repeated call cannot change the wake state.
        self.assertEqual(self.store.record_delivery("tasks", through, "role:alpha",
                                                   "again", now=LATER)["unit"], "read")
        self.assertFalse(self.store.due("tasks", "role:alpha", now=NOW))
        self.store.append("tasks", BODY, "operator", now=NOW)
        self.assertTrue(self.store.due("tasks", "role:alpha", now=NOW))
        with self.assertRaises(Denied):
            self.store.delivered("notes", 1, "role:beta")  # no read grant
    def test_reply_wakes_the_author_it_refers_to(self):
        # A thread queue with no wake list: a reply reaches whoever wrote the message.
        store = QueueStore(self.root, parse_queues({"threads": {
            "write": ["role:*", "operator"], "read": ["role:*", "operator"]}}))
        question = store.append("threads", {"q": "?"}, "role:alpha", now=NOW)
        self.assertFalse((self.root / "wake" / "alpha").exists())
        self.assertFalse(store.due("threads", "role:alpha", now=NOW))
        store.append("threads", {"a": "self"}, "role:alpha", refs=[question["id"]], now=NOW)
        self.assertFalse(store.due("threads", "role:alpha", now=NOW))  # own follow-up is no wake
        reply = store.append("threads", {"a": "!"}, "operator", refs=[question["id"]], now=NOW)
        self.assertTrue((self.root / "wake" / "alpha").exists())
        self.assertFalse((self.root / "wake" / "beta").exists())  # not beta's thread
        self.assertTrue(store.due("threads", "role:alpha", now=NOW))
        self.assertFalse(store.due("threads", "role:beta", now=NOW))
        store.record_delivery("threads", reply["seq"], "role:alpha", "read", now=NOW)
        self.assertFalse(store.due("threads", "role:alpha", now=NOW))
    def test_read_and_delivery_never_cross_an_undelivered_delayed_message(self):
        now = "2026-01-01T00:00:00+00:00"
        later = "2026-01-02T00:00:00+00:00"
        first = self.store.append("notes", {}, "role:alpha", deliver_at=later, now=now)
        second = self.store.append("notes", {}, "host", now=now)
        blocked = self.store.read("notes", "role:alpha", now=now)
        self.assertEqual((blocked["messages"], blocked["next"], blocked["head"],
                          blocked["more"], blocked["delayed"]), ([], 0, 2, True, True))
        with self.assertRaisesRegex(Denied, "undelivered message"):
            self.store.record_delivery("notes", first["seq"], "role:alpha", "read", now=now)
        ready = self.store.read("notes", "role:alpha", now=later)
        self.assertEqual([m["id"] for m in ready["messages"]], [first["id"], second["id"]])
        self.assertEqual((ready["next"], ready["head"], ready["more"], ready["delayed"]),
                         (2, 2, False, False))
        self.deliver(self.store, "notes", first, now=later)
        self.deliver(self.store, "notes", second, now=later)
        self.assertEqual(self.store.read("notes", "role:alpha", now=later)["messages"], [])
    def test_delivery_due_run_does_not_consume_a_later_delayed_wake(self):
        now = "2026-01-01T00:00:00+00:00"
        later = "2026-01-02T00:00:00+00:00"
        due = self.store.append("tasks", BODY, "operator", now=now)
        delayed = self.store.append("tasks", BODY, "operator", now=now, deliver_at=later)
        facts = self.store.pending("tasks", "role:alpha", now=now)
        # A delayed message ends the run: it is neither counted nor delivered,
        # and `through` matches the position a read would reach.
        self.assertEqual((facts["count"], facts["through"]), (1, due["seq"]))
        self.assertEqual(self.store.read("tasks", "role:alpha", now=now)["next"],
                         facts["through"])
        self.store.record_delivery("tasks", due["seq"], "role:alpha", "read", now=now)
        self.assertFalse(self.store.due("tasks", "role:alpha", now=now))
        self.assertTrue(self.store.due("tasks", "role:alpha", now=later))
        # The delayed message can still be read once due, and delivers then.
        page = self.store.read("tasks", "role:alpha", unit="read", now=later)
        self.assertEqual([m["id"] for m in page["messages"]], [delayed["id"]])
        self.assertTrue(self.store.delivered("tasks", delayed["seq"], "role:alpha"))
        self.assertFalse(self.store.due("tasks", "role:alpha", now=later))

    def _indexed_lookups(self, store, queue, actor, now):
        """Compare indexed lookups with a no-index scan; count body loads."""
        real = store._message
        loads = []

        def counted(*args, **kwargs):
            loads.append(1)
            return real(*args, **kwargs)

        def scans():
            return (store.pending(queue, actor, newest=0, now=now),
                    store.due(queue, actor, now=now),
                    store.next_delivery(queue, actor, now=now))

        with patch.object(store, "_message", side_effect=counted):
            indexed_scans = scans()
        with patch.object(store, "_skip_index", return_value=((), ())):
            self.assertEqual(indexed_scans, scans())  # a full scan sees the same facts
            plain_page = store.read(queue, actor, now=now)
        self.assertEqual(store.read(queue, actor, now=now), plain_page)
        return len(loads)  # retention's own cursor check is not a lookup scan

    def test_skip_index_matches_no_index_oracle_after_mutations(self):
        """A seeded mutation stream keeps the derived index equal to a full scan."""
        rng = random.Random(219)
        stamps = (NOW, SOONER, LATER, EVEN_LATER)
        deadlines = (None, SOONER, LATER, EVEN_LATER)
        for trial in range(3):
            store = QueueStore(self.root / f"oracle-{trial}", self.queues)
            seqs: list[int] = []
            delivered: set[int] = set()

            def observe(step):
                for stamp in stamps:
                    with self.subTest(trial=trial, step=step, now=stamp):
                        self._indexed_lookups(store, "tasks", "role:alpha", stamp)

            # Directed opening: a delivered later deadline dominates an
            # earlier one in the same run. Retiring the dominating message
            # must not expose the survivor before its own deadline; dropping
            # the dominated gate during that retention fails here.
            dominating = store.append("tasks", BODY, "operator", now=NOW,
                                      deliver_at=EVEN_LATER)
            survivor = store.append("tasks", BODY, "operator", now=NOW,
                                    deliver_at=LATER)
            live = store.append("tasks", BODY, "operator", now=NOW)
            seqs.extend((dominating["seq"], survivor["seq"], live["seq"]))
            for made in (dominating, survivor):
                store.record_delivery("tasks", made["seq"], "role:alpha", "oracle",
                                      now=NOW, handed=True)
                delivered.add(made["seq"])
            body = store._message("tasks", dominating["seq"])
            store._remove_message("tasks", dominating["seq"], body)
            seqs.remove(dominating["seq"])
            delivered.discard(dominating["seq"])
            facts = store.pending("tasks", "role:alpha", newest=0, now=NOW)
            self.assertEqual((facts["count"], facts["through"], facts["more"]),
                             (0, 1, True))
            observe("dominated-gate-survives-retirement")

            for step in range(12):
                action = rng.choice(("append", "deliver", "retire")) if seqs else "append"
                if action == "append":
                    made = store.append("tasks", BODY, "operator", now=NOW,
                                        deliver_at=rng.choice(deadlines))
                    seqs.append(made["seq"])
                elif action == "deliver":
                    available = [seq for seq in seqs if seq not in delivered]
                    if not available:
                        continue
                    seq = rng.choice(available)
                    store.record_delivery("tasks", seq, "role:alpha", "oracle",
                                          now=rng.choice(stamps), handed=True)
                    delivered.add(seq)
                else:
                    seq = rng.choice(seqs)
                    message = store._message("tasks", seq)
                    if message is not None:
                        store._remove_message("tasks", seq, message)
                    seqs.remove(seq)
                    delivered.discard(seq)
                observe(step)

    def test_gate_validation_cost_is_linear_in_fragmented_runs(self):
        """Fragmented gates are validated in one pass, not one scan per gate."""
        class CountingRuns:
            def __init__(self, values):
                self.values = values
                self.touches = 0

            def __len__(self):
                return len(self.values)

            def __getitem__(self, index):
                self.touches += 1
                return self.values[index]

        for count in (16, 128):
            with self.subTest(count=count):
                runs = [(seq, seq) for seq in range(1, 2 * count, 2)]
                gates = [[seq, LATER] for seq in range(1, 2 * count, 2)]
                observed = CountingRuns(runs)
                checked = queue_module._valid_gates(gates, observed, 2 * count,
                                                     parse=True)
                self.assertEqual([entry[0] for entry in checked],
                                 [seq for seq, _ in gates])
                # A per-gate membership scan touches about count * count runs.
                self.assertLessEqual(observed.touches, 3 * count)
                elapsed = CountingRuns(runs)
                self.assertIsNotNone(queue_module._valid_gates(
                    gates, elapsed, 2 * count, parse=False))
                self.assertLessEqual(elapsed.touches, 3 * count)

        # A crafted fragmented index validates in both the elapsed and the
        # full branch, and fails closed when a gate falls into a run gap.
        store = QueueStore(self.root / "fragmented", self.queues)
        path = self.root / "fragmented" / "queues" / "tasks" / "skip" / "role_alpha.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        runs = [[1, 1], [3, 3], [5, 5]]
        gates = [[1, LATER], [3, SOONER], [5, EVEN_LATER]]
        atomic_write(path, canonical({"runs": runs, "gates": gates, "until": EVEN_LATER}))
        expected = (tuple(map(tuple, runs)), tuple(map(tuple, gates)))
        self.assertEqual(store._skip_index("tasks", "role:alpha", 5,
                                           stamp=queue_module._instant(NOW, "now")),
                         expected)
        self.assertEqual(store._skip_index("tasks", "role:alpha", 5,
                                           stamp=queue_module._instant(EVEN_LATER, "now")),
                         (expected[0], ()))
        atomic_write(path, canonical({"runs": runs,
                                      "gates": [[1, LATER], [2, SOONER]],
                                      "until": EVEN_LATER}))
        self.assertEqual(store._skip_index("tasks", "role:alpha", 5), ((), ()))

    def test_expired_delayed_head_and_delivered_suffix_skip_independently_of_history(self):
        """An expired delivered deadline joins its delivered run once it is due."""
        loads = []
        for count in (16, 128):
            store = QueueStore(self.root / f"expired-{count}", self.queues)
            for index in range(count):
                options = {"deliver_at": LATER} if index == 0 else {}
                store.append("tasks", BODY, "operator", now=NOW, **options)
            for seq in range(1, count + 1):
                store.record_delivery("tasks", seq, "role:alpha", "read", now=LATER)
            # At an earlier observation time the delivered message is still a
            # boundary: the run may not be crossed even though it has a fact.
            self._indexed_lookups(store, "tasks", "role:alpha", NOW)
            loads.append(self._indexed_lookups(store, "tasks", "role:alpha", LATER))
            facts = store.pending("tasks", "role:alpha", newest=0, now=LATER)
            self.assertEqual((facts["count"], facts["through"], facts["more"]),
                             (0, count, False))
            self.assertFalse(store.due("tasks", "role:alpha", now=LATER))
            self.assertIsNone(store.next_delivery("tasks", "role:alpha", now=LATER))
        # Crossing the whole run costs no body load, at either retained size.
        self.assertEqual(loads, [0, 0])

    def test_undelivered_head_and_delivered_suffix_skip_independently_of_history(self):
        """A delivered run after one non-waking head is skipped without crossing it."""
        loads = []
        for count in (16, 128):
            store = QueueStore(self.root / f"head-{count}", self.queues)
            store.append("notes", {}, "host", now=NOW)  # no wake list for role:alpha
            for index in range(1, count):
                made = store.append("notes", {}, "host", now=NOW)
                self.deliver(store, "notes", made, readers=("role:alpha",), now=NOW)
            loads.append(self._indexed_lookups(store, "notes", "role:alpha", NOW))
            facts = store.pending("notes", "role:alpha", newest=1, now=NOW)
            self.assertEqual((facts["count"], facts["through"], facts["more"]),
                             (1, count, False))
            self.assertEqual([message["seq"] for message in facts["messages"]], [1])
            self.assertFalse(store.due("notes", "role:alpha", now=NOW))
            self.assertIsNone(store.next_delivery("notes", "role:alpha", now=NOW))
        # Each scan loads only the head, whatever the retained suffix length.
        self.assertEqual(loads, [3, 3])

    def test_delivered_future_message_inside_a_run_still_stops_the_scan(self):
        """A handoff fact cannot hide the deadline boundary at an earlier now."""
        first = self.store.append("tasks", BODY, "operator", now=NOW)
        future = self.store.append("tasks", BODY, "operator", now=NOW, deliver_at=LATER)
        tail = self.store.append("tasks", BODY, "operator", now=NOW)
        self.store.append("tasks", BODY, "operator", now=NOW)  # undelivered wake
        self.deliver(self.store, "tasks", first, readers=("role:alpha",), now=NOW)
        self.store.record_delivery("tasks", future["seq"], "role:alpha", "opening",
                                   now=NOW, handed=True)
        self.deliver(self.store, "tasks", tail, readers=("role:alpha",), now=NOW)
        for index, stamp in enumerate((NOW, LATER)):
            with self.subTest(now=stamp):
                self._indexed_lookups(self.store, "tasks", "role:alpha", stamp)
        before = self.store.pending("tasks", "role:alpha", newest=0, now=NOW)
        self.assertEqual((before["count"], before["through"], before["more"]), (0, 1, True))
        self.assertEqual(self.store.read("tasks", "role:alpha", now=NOW)["next"], 1)
        self.assertTrue(self.store.read("tasks", "role:alpha", now=NOW)["delayed"])
        self.assertFalse(self.store.due("tasks", "role:alpha", now=NOW))
        self.assertIsNone(self.store.next_delivery("tasks", "role:alpha", now=NOW))
        after = self.store.pending("tasks", "role:alpha", newest=0, now=LATER)
        self.assertEqual((after["count"], after["through"]), (1, 4))
        self.assertTrue(self.store.due("tasks", "role:alpha", now=LATER))

    def test_elapsed_gates_ignored_via_until_without_rewriting(self):
        """Elapsed gates are ignored via until; the file keeps every gate."""
        store = QueueStore(self.root / "compacted", self.queues)
        elapsed = [store.append("tasks", BODY, "operator", now=NOW, deliver_at=LATER)
                   for _ in range(3)]
        future = store.append("tasks", BODY, "operator", now=NOW, deliver_at=EVEN_LATER)
        store.append("tasks", BODY, "operator", now=NOW)  # undelivered wake
        for made in (*elapsed, future):
            store.record_delivery("tasks", made["seq"], "role:alpha", "opening",
                                  now=NOW, handed=True)
        path = self.root / "compacted" / "queues" / "tasks" / "skip" / "role_alpha.json"
        seqs = [made["seq"] for made in (*elapsed, future)]
        stored = json.loads(path.read_text())
        self.assertEqual(stored["until"], EVEN_LATER)
        self.assertEqual([gate[0] for gate in stored["gates"]], seqs)
        # Simulate legacy state for the one-time upgrade.
        atomic_write(path, canonical({"runs": stored["runs"], "gates": stored["gates"]}))
        self.assertNotIn("until", json.loads(path.read_text()))

        # (a) Before the deadline every gate is still recorded and still blocks.
        self._indexed_lookups(store, "tasks", "role:alpha", NOW)
        before = store.pending("tasks", "role:alpha", newest=0, now=NOW)
        self.assertEqual((before["count"], before["through"], before["more"]), (0, 0, True))
        page = store.read("tasks", "role:alpha", now=NOW)
        self.assertEqual((page["next"], page["delayed"]), (0, True))
        # One lookup upgraded legacy state, preserving every gate.
        upgraded = json.loads(path.read_text())
        self.assertEqual(upgraded["until"], EVEN_LATER)
        self.assertEqual([gate[0] for gate in upgraded["gates"]], seqs)
        self.assertEqual(upgraded["runs"], stored["runs"])
        upgraded_bytes = path.read_bytes()
        # The retention path without a stamp still sees all gates unfiltered.
        self.assertEqual(store._skip_index("tasks", "role:alpha", 5)[1],
                         tuple((seq, LATER) for seq in seqs[:3])
                         + ((future["seq"], EVEN_LATER),))

        # (d) At LATER elapsed gates are crossed but the future gate still stops the scan.
        self._indexed_lookups(store, "tasks", "role:alpha", LATER)
        mid = store.pending("tasks", "role:alpha", newest=2, now=LATER)
        self.assertEqual((mid["count"], mid["through"], mid["more"]), (0, 3, True))
        mid_page = store.read("tasks", "role:alpha", now=LATER)
        self.assertEqual((mid_page["next"], mid_page["delayed"]), (3, True))
        self.assertFalse(store.due("tasks", "role:alpha", now=LATER))
        self.assertIsNone(store.next_delivery("tasks", "role:alpha", now=LATER))
        self.assertEqual([gate[0] for gate in json.loads(path.read_text())["gates"]], seqs)
        self.assertEqual(path.read_bytes(), upgraded_bytes)

        def lookups(stamp):
            return (store.pending("tasks", "role:alpha", newest=2, now=stamp),
                    store.due("tasks", "role:alpha", now=stamp),
                    store.next_delivery("tasks", "role:alpha", now=stamp),
                    store.read("tasks", "role:alpha", now=stamp))

        real = queue_module._instant
        parsed = []

        def counting(value, where):
            if where == "deliver_at":
                parsed.append(value)
            return real(value, where)

        # (b) At the max deadline the upgraded until lets repeated observations
        # skip parsing gate deadlines while seeing the same facts as a full scan.
        with patch.object(queue_module, "_instant", side_effect=counting):
            first = lookups(EVEN_LATER)
            self.assertEqual(parsed, [])
            for _ in range(3):
                self.assertEqual(lookups(EVEN_LATER), first)
            self.assertEqual(parsed, [])
        self.assertEqual(path.read_bytes(), upgraded_bytes)
        self.assertEqual(json.loads(path.read_text())["until"], EVEN_LATER)
        self.assertEqual([gate[0] for gate in json.loads(path.read_text())["gates"]], seqs)
        self._indexed_lookups(store, "tasks", "role:alpha", EVEN_LATER)
        self.assertEqual((first[0]["count"], first[0]["through"]), (1, 5))
        self.assertEqual([m["seq"] for m in first[0]["messages"]], [5])
        runs, gates = store._skip_index("tasks", "role:alpha", 5,
                                        stamp=real(EVEN_LATER, "now"), compact=True)
        self.assertEqual(runs, ((1, 4),))
        self.assertEqual(gates, ())
        self.assertEqual(path.read_bytes(), upgraded_bytes)

        # (c) An earlier explicit now after a later one still sees the gates.
        self._indexed_lookups(store, "tasks", "role:alpha", NOW)
        again = store.pending("tasks", "role:alpha", newest=0, now=NOW)
        self.assertEqual((again["count"], again["through"], again["more"]), (0, 0, True))
        self.assertTrue(store.read("tasks", "role:alpha", now=NOW)["delayed"])
        self.assertEqual([gate[0] for gate in json.loads(path.read_text())["gates"]], seqs)

        # (e) Malformed gate structure or invalid until fails closed without rewrite.
        stamp = real(EVEN_LATER, "now")
        for payload in (
            canonical({"runs": [[1, 4]], "gates": [[1, "not-a-time"], [4, EVEN_LATER]]}),
            canonical({"runs": [[1, 4]], "gates": [[5, LATER]]}),
            canonical({"runs": [[1, 4]],
                       "gates": [[1, LATER], [2, LATER], [3, LATER], [4, EVEN_LATER]],
                       "until": "not-a-time"}),
            canonical({"runs": [[1, 4]], "gates": [[1, LATER]], "until": 123}),
            canonical({"runs": [[1, 4]], "gates": [[5, LATER]], "until": EVEN_LATER}),
        ):
            with self.subTest(payload=payload[:60]):
                atomic_write(path, payload)
                self.assertEqual(store._skip_index("tasks", "role:alpha", 5,
                                                   stamp=stamp, compact=True), ((), ()))
                self._indexed_lookups(store, "tasks", "role:alpha", LATER)
                self.assertEqual(path.read_bytes(), payload)

    def test_lookup_projections_never_write_queue_state(self):
        """Read projections stay read-only even on a legacy skip index."""
        store = QueueStore(self.root / "readonly", self.queues)
        delayed = store.append("tasks", BODY, "operator", now=NOW, deliver_at=LATER)
        store.record_delivery("tasks", delayed["seq"], "role:alpha", "opening",
                              now=NOW, handed=True)
        path = self.root / "readonly" / "queues" / "tasks" / "skip" / "role_alpha.json"
        stored = json.loads(path.read_text())
        atomic_write(path, canonical({"runs": stored["runs"], "gates": stored["gates"]}))
        before = {child: child.read_bytes() for child in self.root.rglob("*")
                  if child.is_file()}

        with patch.object(queue_module, "atomic_write",
                          side_effect=AssertionError("read-only lookup wrote")):
            store.pending("tasks", "role:alpha", newest=0, now=NOW)
            store.due("tasks", "role:alpha", now=NOW)
            store.next_delivery("tasks", "role:alpha", now=NOW)

        after = {child: child.read_bytes() for child in self.root.rglob("*")
                 if child.is_file()}
        self.assertEqual(after, before)
        self.assertNotIn("until", json.loads(path.read_text()))

    def test_corrupt_skip_index_fails_closed_to_a_full_scan(self):
        """Malformed derived state never licenses skipping undelivered rows."""
        message = self.store.append("tasks", BODY, "operator", now=NOW)
        path = self.root / "queues" / "tasks" / "skip" / "role_alpha.json"
        for payload in (b"not json", canonical({"runs": [[1, 2]], "gates": []}),
                        canonical({"runs": [[1, 1]], "gates": [[2, LATER]]})):
            with self.subTest(payload=payload[:40]):
                atomic_write(path, payload)
                self._indexed_lookups(self.store, "tasks", "role:alpha", NOW)
                facts = self.store.pending("tasks", "role:alpha", newest=0, now=NOW)
                self.assertEqual((facts["count"], facts["through"]), (1, 1))
        self.deliver(self.store, "tasks", message, readers=("role:alpha",), now=NOW)
        self.assertEqual(self.store.pending("tasks", "role:alpha", now=NOW)["count"], 0)

    def test_removal_retires_the_messages_entry_from_delivered_runs(self):
        """Retention removes a message's derived skip entry with its facts."""
        raw = copy.deepcopy(DECLARATIONS)
        raw["events"] = {"write": ["host"], "read": ["operator", "role:alpha"],
                         "retain_last": 2}
        store = QueueStore(self.root / "retained-runs", parse_queues(raw))
        first = store.append("events", {}, "host", now=NOW)
        second = store.append("events", {}, "host", now=NOW)
        store.record_delivery("events", first["seq"], "role:alpha", "read", now=NOW)
        store.record_delivery("events", second["seq"], "role:alpha", "read", now=NOW)
        path = self.root / "retained-runs" / "queues" / "events" / "skip" / "role_alpha.json"
        self.assertEqual(json.loads(path.read_text())["runs"], [[1, 2]])
        store.append("events", {}, "host", now=NOW)
        self.assertEqual(json.loads(path.read_text())["runs"], [[2, 2]])
        self.assertEqual(store.pending("events", "role:alpha", newest=0, now=NOW)["count"], 1)

    def test_floor_never_crosses_a_delayed_message(self):
        """The derived floor preserves exact head-of-line for delayed messages."""
        due = self.store.append("tasks", BODY, "operator", now=NOW)
        delayed = self.store.append("tasks", BODY, "operator", now=NOW, deliver_at=LATER)
        tail = self.store.append("tasks", BODY, "operator", now=NOW)
        self.deliver(self.store, "tasks", due, readers=("role:alpha",), now=NOW)
        self.deliver(self.store, "tasks", tail, readers=("role:alpha",), now=NOW)  # delivered out of order
        # The delayed message in between is not crossed even though the tail
        # already has a delivery fact: at NOW it still bounds every due scan.
        self.assertFalse(self.store.due("tasks", "role:alpha", now=NOW))
        self.assertEqual(self.store.pending("tasks", "role:alpha", now=NOW)["count"], 0)
        self.assertEqual(self.store.next_delivery("tasks", "role:alpha", now=NOW),
                         _instant(LATER, "deliver_at"))
        # Once due and delivered, the tail's earlier fact becomes reachable and
        # the scan is clean at the later observation time too.
        self.deliver(self.store, "tasks", delayed, readers=("role:alpha",), now=LATER)
        self.assertEqual(self.store.pending("tasks", "role:alpha", now=LATER)["count"], 0)
        self.assertIsNone(self.store.next_delivery("tasks", "role:alpha", now=LATER))

    def test_delivery_facts_are_durable_and_idempotent(self):
        first = self.store.append("notes", {}, "host", now=NOW)
        page = self.store.read("notes", "role:alpha", now=NOW)
        self.assertEqual(([m["id"] for m in page["messages"]], page["next"], page["head"],
                          page["more"]), ([first["id"]], 1, 1, False))
        self.assertEqual(self.store.read("notes", "role:alpha", now=NOW)["messages"],
                         page["messages"])  # a plain read consumes no cursor
        self.assertEqual(self.store.record_delivery("notes", 1, "role:alpha", "read",
                                                   now=NOW)["unit"], "read")
        self.assertEqual(self.store.read("notes", "role:alpha", now=NOW)["messages"], [])
        second = self.store.append("notes", {}, "host", now=NOW)
        durable = QueueStore(self.root, self.queues)
        explicit = durable.read("notes", "role:alpha", cursor=0, now=NOW)
        self.assertEqual([m["id"] for m in explicit["messages"]], [first["id"], second["id"]])
        self.assertEqual([m["id"] for m in durable.read("notes", "role:alpha", now=NOW)["messages"]],
                         [second["id"]])
        self.assertEqual(durable.record_delivery("notes", 1, "role:alpha", "again",
                                                now=LATER)["unit"], "read")
        self.assertEqual(durable.record_delivery("notes", 2, "role:alpha", "read",
                                                now=NOW)["unit"], "read")
        for seq in (-1, 3, "1"):
            with self.subTest(seq=seq), self.assertRaises(Denied):
                durable.read("notes", "role:alpha", cursor=seq, now=NOW)
        with self.assertRaises(Denied):
            durable.read("notes", "role:alpha", limit=PAGE_MAX + 1, now=NOW)
    def test_references_in_both_directions(self):
        target = self.store.append("checks", {}, "host")
        referring = self.store.append("tasks", BODY, "role:alpha",
                                      refs=[target["id"], target["id"]])
        other = self.store.append("checks", {}, "host", refs=[target["id"]])
        index = self.root / "queues" / "refs" / target["id"] / "to.json"
        entries = json.loads(index.read_bytes())
        self.assertEqual(entries, [{key: row[key] for key in ("id", "queue", "seq", "author")}
                                   for row in (referring, other)])
        del entries[1]["author"]  # readers accept mixed new and legacy pointers
        atomic_write(index, canonical(entries))
        self.assertEqual(self.store.message(target["id"], "role:alpha"), target)
        to = self.store.refs(target["id"], "to", "role:alpha")
        self.assertEqual(index.read_bytes(), canonical(entries))
        self.assertEqual([m["id"] for m in to["messages"]],
                         sorted([referring["id"], other["id"]]))
        self.assertEqual([m["id"] for m in self.store.refs(referring["id"], "from", "role:alpha")["messages"]],
                         [target["id"]])
        self.assertEqual([m["id"] for m in self.store.refs(target["id"], "to", "role:gamma")["messages"]],
                         [other["id"]])
        page = self.store.refs(target["id"], "to", "role:alpha", limit=1)
        self.assertEqual(len(page["messages"]), 1)
        self.assertTrue(page["more"])
        rest = self.store.refs(target["id"], "to", "role:alpha", limit=1, cursor=page["next"])
        self.assertEqual(len(rest["messages"]), 1)
        self.assertFalse(rest["more"])
        for call in (lambda: self.store.refs(target["id"], "sideways", "role:alpha"),
                     lambda: self.store.refs(referring["id"], "from", "role:gamma"),
                     lambda: self.store.refs("c" * 32, "to", "role:alpha"),
                     lambda: self.store.append("checks", {}, "host", refs=["d" * 32]),
                     lambda: self.store.append("tasks", BODY, "role:gamma",
                                               refs=[self.store.append("notes", {}, "role:alpha")["id"]])):
            with self.assertRaises(Denied):
                call()

    def test_by_id_handoff_honours_deadline_and_grant(self):
        """A by-id body is handed over only when due; refs remains a listing."""
        delayed = self.store.append("tasks", BODY, "operator", now=NOW, deliver_at=LATER)
        for options in ({}, {"unit": "probe"}):
            with self.subTest(options=options), self.assertRaises(Denied):
                self.store.message(delayed["id"], "role:alpha", now=NOW, **options)
            self.assertFalse(self.store.delivered("tasks", delayed["seq"], "role:alpha"))
        # An authorized reader can still find a pending reference by id, but
        # the listing withholds its body and records no handoff.
        reply = self.store.append("tasks", BODY, "role:alpha", now=NOW,
                                  refs=[delayed["id"]])
        self.assertEqual([m["id"] for m in
                          self.store.refs(delayed["id"], "to", "role:alpha",
                                          now=NOW)["messages"]],
                         [reply["id"]])
        pending = self.store.refs(reply["id"], "from", "role:alpha", now=NOW)["messages"]
        self.assertEqual([m["id"] for m in pending], [delayed["id"]])
        self.assertNotIn("body", pending[0])
        self.assertFalse(self.store.delivered("tasks", delayed["seq"], "role:alpha"))
        # No grant bypass at the deadline, with or without a delivery unit.
        for options in ({}, {"unit": "probe"}):
            with self.subTest(options=options), self.assertRaises(Denied):
                self.store.message(delayed["id"], "role:gamma", now=LATER, **options)
        # Exact deadline is due: a pure read hands the body over but credits
        # nothing, and the delayed wake is still live until a unit reads it.
        self.assertEqual(self.store.message(delayed["id"], "role:alpha", now=LATER), delayed)
        self.assertFalse(self.store.delivered("tasks", delayed["seq"], "role:alpha"))
        self.assertTrue(self.store.due("tasks", "role:alpha", now=LATER))
        self.assertEqual(self.store.message(delayed["id"], "role:alpha", unit="probe",
                                            now=LATER), delayed)
        self.assertEqual(self.store._delivery("tasks", delayed["seq"], "role:alpha"),
                         {"unit": "probe", "at": LATER})
        self.assertEqual(self.store.message(delayed["id"], "role:alpha", unit="other",
                                            now=LATER), delayed)
        self.assertEqual(self.store._delivery("tasks", delayed["seq"], "role:alpha"),
                         {"unit": "probe", "at": LATER})
        self.assertFalse(self.store.due("tasks", "role:alpha", now=LATER))

    def test_reference_listing_honours_release_time_and_accounts_handoff(self):
        delayed = self.store.append("tasks", BODY, "operator", now=NOW, deliver_at=LATER)
        reply = self.store.append("tasks", BODY, "role:beta", now=NOW,
                                  refs=[delayed["id"]])
        for options in ({}, {"unit": "probe"}):
            with self.subTest(options=options):
                rows = self.store.refs(reply["id"], "from", "role:alpha",
                                       now=NOW, **options)["messages"]
                self.assertEqual([m["id"] for m in rows], [delayed["id"]])
                self.assertNotIn("body", rows[0])
                self.assertEqual(rows[0]["deliver_at"], LATER)
                self.assertFalse(self.store.delivered("tasks", delayed["seq"], "role:alpha"))
        # A due reference in the other direction is an actual handoff when a
        # unit is supplied; its delivery fact consumes the wake.
        rows = self.store.refs(delayed["id"], "to", "role:alpha", now=NOW,
                               unit="probe")["messages"]
        self.assertEqual(rows, [reply])
        self.assertEqual(self.store._delivery("tasks", reply["seq"], "role:alpha"),
                         {"unit": "probe", "at": NOW})
        # Exact deadline: a pure listing hands the body over but credits
        # nothing; a unit listing then credits it once and consumes the wake.
        rows = self.store.refs(reply["id"], "from", "role:alpha", now=LATER)["messages"]
        self.assertEqual(rows, [delayed])
        self.assertFalse(self.store.delivered("tasks", delayed["seq"], "role:alpha"))
        rows = self.store.refs(reply["id"], "from", "role:alpha", now=LATER,
                               unit="probe")["messages"]
        self.assertEqual(rows, [delayed])
        self.assertEqual(self.store._delivery("tasks", delayed["seq"], "role:alpha"),
                         {"unit": "probe", "at": LATER})
        self.assertFalse(self.store.due("tasks", "role:alpha", now=LATER))
        for options in ({"unit": 3}, {"unit": "x" * (_DELIVERY_UNIT_MAX + 1)}):
            with self.subTest(options=options), self.assertRaises(Denied):
                self.store.refs(reply["id"], "from", "role:alpha", now=LATER, **options)

    def test_pages_are_bounded_and_paged(self):
        for index in range(PAGE_MAX + 3):
            self.store.append("notes", {"n": index}, "host", now=NOW)
        first = self.store.read("notes", "role:alpha", limit=PAGE_MAX, now=LATER)
        self.assertEqual((len(first["messages"]), first["next"], first["head"], first["more"]),
                         (PAGE_MAX, PAGE_MAX, PAGE_MAX + 3, True))
        second = self.store.read("notes", "role:alpha", cursor=first["next"],
                                 limit=PAGE_MAX, now=LATER)
        self.assertEqual((len(second["messages"]), second["more"]), (3, False))
        self.assertEqual(second["messages"][0]["seq"], PAGE_MAX + 1)
        with self.assertRaises(Denied):
            self.store.read("notes", "role:alpha", limit=0, now=LATER)

    def test_zero_body_retention_keeps_messages_until_explicit_removal(self):
        raw = copy.deepcopy(DECLARATIONS)
        raw["notes"]["retain_days"] = 0
        raw["notes"]["remove"] = ["host"]
        store = QueueStore(self.root / "durable", parse_queues(raw))
        old = store.append("notes", {}, "host", now=OLD)
        for reader in ("role:alpha", "operator"):
            store.read("notes", reader, unit="test", now=NOW)
        self.assertEqual(store.message(old["id"], "role:alpha", now=NOW)["id"], old["id"])
        removed = store.remove(old["id"], "host", now=NOW)
        self.assertEqual(removed["removed"]["id"], old["id"])
        removed_view = store.message(old["id"], "role:alpha", now=NOW)
        self.assertEqual(removed_view["removed"]["id"], old["id"])
        self.assertNotIn("body", removed_view)

    def test_retention_needs_all_readers_age_and_no_referrers(self):
        old = self.store.append("notes", {}, "host", now=OLD)
        self.store.read("notes", "role:alpha", now=NOW)  # no delivery fact yet
        self.assertEqual(self.store.message(old["id"], "role:alpha"), old)
        self.deliver(self.store, "notes", old, now=NOW)
        self.store.read("notes", "role:alpha", now=NOW)  # all readers covered
        with self.assertRaises(Denied):
            self.store.message(old["id"], "role:alpha")

        target = self.store.append("notes", {}, "role:alpha", now=OLD)
        referring = self.store.append("notes", {}, "role:alpha", now=OLD, refs=[target["id"]])
        self.deliver(self.store, "notes", target, now=NOW)
        self.deliver(self.store, "notes", referring, now=NOW)
        self.store.read("notes", "role:alpha", now=NOW)
        self.assertEqual(self.store.message(target["id"], "role:alpha"), target)
        with self.assertRaises(Denied):
            self.store.message(referring["id"], "role:alpha")
        self.deliver(self.store, "notes", target, now=NOW)
        self.store.read("notes", "role:alpha", now=NOW)
        with self.assertRaises(Denied):
            self.store.message(target["id"], "role:alpha")

    def test_count_retention_crosses_a_referred_message(self):
        """One live ref must not freeze the prefix, grow the queue or serve stale facts."""
        raw = copy.deepcopy(DECLARATIONS)
        raw["events"] = {"write": ["host"], "read": ["role:*", "operator"], "retain_last": 1}
        root = self.root / "counted"
        store = QueueStore(root, parse_queues(raw))
        pinned = store.append("events", {"n": 1}, "host")
        referrer = store.append("notes", {}, "role:alpha", now=OLD, refs=[pinned["id"]])
        # One seeded pass of MAX_RETENTION_SCAN messages, then two real
        # appends: the first scans the full bound (including the referred seq
        # 1), the second crosses it and advances retain.json past it. That is
        # the same boundary coverage as appending every filler separately.
        total = MAX_RETENTION_SCAN + 3
        seed_messages(root, "events", 2, MAX_RETENTION_SCAN,
                      author="host", body=lambda seq: {"n": seq})
        for number in range(MAX_RETENTION_SCAN + 2, total + 1):
            store.append("events", {"n": number}, "host")

        queue = root / "queues" / "events"
        retained = json.loads((queue / "retain.json").read_text())
        self.assertGreater(retained["seq"], MAX_RETENTION_SCAN)
        live = sorted(json.loads(p.read_text())["body"]["n"]
                      for p in (queue / "messages").glob("*.json"))
        self.assertEqual(live, [1, total])  # the pinned one and the newest one
        self.assertEqual(store.message(pinned["id"], "role:alpha")["seq"], 1)
        page = store.pending("events", "role:worker", newest=PAGE_MAX)
        self.assertEqual([m["body"]["n"] for m in page["messages"]], [total])
        self.assertEqual((page["count"], page["more"], page["through"]), (1, False, total))

        # The pinned file's end of life is the removal of its last referrer.
        self.deliver(store, "notes", referrer, now=NOW)
        store.read("notes", "role:alpha", now=NOW)
        self.assertFalse((queue / "messages" / f"{pinned['seq']:020d}.json").exists())
        with self.assertRaises(Denied):
            store.message(pinned["id"], "role:alpha")

    def test_delivery_crosses_retention_removed_prefix(self):
        old = self.store.append("notes", {}, "host", now=OLD)
        self.deliver(self.store, "notes", old, now=NOW)
        current = self.store.append("notes", {}, "host", now=NOW)
        self.assertFalse((self.root / "queues" / "notes" / "messages"
                          / f"{old['seq']:020d}.json").exists())
        declared = copy.deepcopy(DECLARATIONS)
        declared["notes"]["read"] = ["role:alpha", "operator", "role:beta"]
        added_reader = QueueStore(self.root, parse_queues(declared))
        page = added_reader.read("notes", "role:beta", now=LATER)
        self.assertEqual([row["seq"] for row in page["messages"]], [current["seq"]])
        self.assertEqual(added_reader.record_delivery("notes", current["seq"], "role:beta",
                                                     "read", now=LATER)["unit"], "read")
        self.assertEqual(added_reader.read("notes", "role:beta", now=LATER)["messages"], [])
    def test_wildcard_reader_never_loses_a_message_to_retention(self):
        message = self.store.append("checks", {}, "host", now=OLD)
        self.deliver(self.store, "checks", message, readers=("host", "role:alpha", "operator"))
        self.store.read("checks", "host", now=NOW)
        self.assertEqual(self.store.message(message["id"], "role:alpha"), message)

    def test_explicit_unread_expiry_removes_old_wildcard_message(self):
        raw = copy.deepcopy(DECLARATIONS)
        raw["checks"].update(retain_days=1, expire_unread=True)
        store = QueueStore(self.root / "expire-unread", parse_queues(raw))
        message = store.append("checks", {}, "host", now=OLD)

        store.read("checks", "host", now=NOW)

        with self.assertRaises(Denied):
            store.message(message["id"], "role:alpha", now=NOW)

    def test_age_expiry_can_couple_to_named_ref_targets_and_replay_cleanup(self):
        common = {"write": ["host"], "read": ["host", "role:*"], "remove": ["host"]}
        expiring = {**common, "retain_days": 1, "expire_unread": True}
        queues = parse_queues({
            "coupled": {**expiring, "expire_with_ref_targets": ["target"]},
            "plain": expiring,
            "target": {**common, "retain_days": 0, "operation_retain_days": 2},
            "other": {**common, "retain_days": 0},
        })
        root = self.root / "coupled-expiry"
        store = QueueStore(root, queues)
        target = store.append("target", {}, "host", now=NOW)
        pin = store.append("other", {}, "host", refs=[target["id"]], now=NOW)
        coupled = store.append("coupled", {}, "host", refs=[target["id"]], now=NOW)
        unrelated = store.append("coupled", {}, "host", refs=[pin["id"]], now=NOW)
        plain = store.append("plain", {}, "host", refs=[target["id"]], now=NOW)

        store.read("plain", "host", now=SOONER)
        store.read("coupled", "host", now=SOONER)
        self.assertIsNone(store._message("plain", plain["seq"]))
        self.assertIsNone(store._message("coupled", unrelated["seq"]))
        self.assertIsNotNone(store._message("coupled", coupled["seq"]))  # live named target
        store.remove(target["id"], "host", now=SOONER)
        store.read("target", "host", now=LATER)
        store.read("coupled", "host", now=LATER)
        self.assertIsNotNone(store._message("coupled", coupled["seq"]))  # removal still retryable

        store.read("target", "host", now=EVEN_LATER)
        store.read("coupled", "host", now=EVEN_LATER)
        self.assertIsNotNone(store._message("coupled", coupled["seq"]))  # other referrer
        store.remove(pin["id"], "host", now=EVEN_LATER)
        with (patch.object(store, "_retire_tombstone", side_effect=OSError("interrupted coupled cleanup")),
              self.assertRaisesRegex(OSError, "interrupted coupled cleanup")):
            store.read("coupled", "host", now=EVEN_LATER)
        self.assertEqual(store._refs_to(target["id"]), [])
        self.assertIsNotNone(store._removed("target", target["seq"]))
        self.assertTrue(store._retire_pending(coupled["id"]))

        reopened = QueueStore(root, queues)
        reopened.read("coupled", "host", now=EVEN_LATER)  # no target sweep
        self.assertIsNone(reopened._message("coupled", coupled["seq"]))
        self.assertIsNone(reopened._removed("target", target["seq"]))
        self.assertIsNone(reopened._id_pointer(target["id"]))
        self.assertFalse(reopened._retire_pending(coupled["id"]))

    def test_coupled_expiry_fails_closed_if_target_ref_index_is_missing(self):
        common = {"write": ["host"], "read": ["host"], "remove": ["host"]}
        queues = parse_queues({
            "proof": {**common, "retain_days": 1, "expire_unread": True,
                      "expire_with_ref_targets": ["target"]},
            "target": {**common, "retain_days": 0, "operation_retain_days": 2},
        })
        root = self.root / "missing-target-ref-index"
        store = QueueStore(root, queues)
        target = store.append("target", {}, "host", now=NOW)
        proof = store.append("proof", {}, "host", refs=[target["id"]], now=NOW)
        store.remove(target["id"], "host", now=SOONER)
        # Compact the target operation but leave its tombstone pinned by proof.
        store.read("target", "host", now=EVEN_LATER)
        self.assertIsNotNone(store._id_pointer(target["id"]))
        (root / "queues" / "refs" / target["id"] / "to.json").unlink()

        # A missing reverse index is not evidence that the source ref vanished.
        store.read("proof", "host", now=EVEN_LATER)
        self.assertIsNotNone(store._message("proof", proof["seq"]))
        self.assertIsNotNone(store._id_pointer(target["id"]))

    def test_refused_append_does_not_poison_recovery(self):
        # checks grants host both writing and reading, so a host-authored
        # message is readable by role:alpha without an author credit.
        target = self.store.append("checks", {}, "host", now=NOW)
        # Seed exactly MAX_REFS referring messages so the index is full at the
        # boundary the next append must refuse; no appended filler is needed.
        seed_messages(self.root, "checks", 2, MAX_REFS, author="host",
                      body=lambda seq: {"n": seq - 2}, refs=[target["id"]])
        with self.assertRaisesRegex(Denied, "Reference index is full"):
            self.store.append("checks", {"n": MAX_REFS}, "host", refs=[target["id"]], now=NOW)
        intent = self.root / "queues" / "intent.json"
        self.assertFalse(intent.exists())
        page = self.store.read("checks", "role:alpha", limit=1, now=LATER)
        self.assertEqual(len(page["messages"]), 1)
        self.assertEqual(self.store.record_delivery("checks", page["messages"][0]["seq"],
                                                   "role:alpha", "read", now=LATER)["unit"],
                         "read")
        self.assertEqual(self.store.append("checks", {}, "host", now=NOW)["seq"], MAX_REFS + 2)

    def test_poisoned_intent_is_discarded_without_wedging_the_store(self):
        target = self.store.append("notes", {}, "role:alpha")
        # A full ref index is the precondition for discarding the poisoned
        # intent; seed the exact MAX_REFS entries directly.
        seed_messages(self.root, "notes", 2, MAX_REFS, author="role:alpha",
                      body=lambda seq: {"n": seq - 2}, refs=[target["id"]])
        intent = self.root / "queues" / "intent.json"
        poison = {"queue": "notes", "seq": MAX_REFS + 2, "id": "f" * 32,
                  "author": "role:alpha", "at": "2026-01-01T00:00:00+00:00",
                  "deliver_at": None, "refs": [target["id"]], "body": {}}
        atomic_write(intent, canonical({"message": poison}))
        with self.assertRaisesRegex(Denied, "Reference index is full"):
            self.store.read("notes", "role:alpha", limit=1)
        self.assertFalse(intent.exists())
        self.assertEqual(self.store.append("notes", {}, "role:alpha")["seq"], MAX_REFS + 2)

    def test_delayed_intent_for_removed_queue_recovers_without_wedging(self):
        # Both sides of the delivery instant: a due replay must also finish
        # without the declaration it would otherwise use to emit wakes.
        for deliver_at in (instant(1), instant(-1)):
            with self.subTest(deliver_at=deliver_at), tempfile.TemporaryDirectory() as work:
                root = Path(work)
                atomic = root / "queues" / "intent.json"
                message = {"queue": "checks", "seq": 1, "id": "b" * 32, "author": "host",
                           "at": "2026-01-01T00:00:00+00:00", "deliver_at": deliver_at,
                           "refs": [], "body": {}}
                atomic_write(atomic, canonical({"message": message}))
                reduced = QueueStore(root, parse_queues({"notes": DECLARATIONS["notes"]}))
                self.assertEqual(reduced.read("notes", "role:alpha")["messages"], [])
                self.assertFalse(atomic.exists())
                self.assertTrue((root / "queues" / "checks" / "messages"
                                 / f"{message['seq']:020d}.json").exists())
                self.assertFalse((root / "wake" / "alpha").exists())
                self.assertEqual(reduced.append("notes", {}, "role:alpha")["seq"], 1)

    def test_interrupted_append_is_completed_on_recovery(self):
        first = self.store.append("notes", {}, "role:alpha")
        message = dict(first)
        message["seq"], message["id"] = 2, "e" * 32
        message["refs"] = [first["id"]]
        intent = self.root / "queues" / "intent.json"
        index = self.root / "queues" / "refs" / first["id"] / "to.json"
        body = self.root / "queues" / "notes" / "messages" / f"{message['seq']:020d}.json"
        # An older writer persisted the message and the legacy pointer before stopping.
        atomic_write(intent, canonical({"message": message}))
        atomic_write(body, canonical(message))
        legacy = {key: message[key] for key in ("id", "queue", "seq")}
        atomic_write(index, canonical([legacy]))
        resumed = QueueStore(self.root, self.queues)
        page = resumed.read("notes", "role:alpha", cursor=0)
        self.assertEqual(page["head"], 2)
        self.assertEqual([m["id"] for m in page["messages"]], [first["id"], message["id"]])
        self.assertFalse(intent.exists())
        expected = [{**legacy, "author": "role:alpha"}]
        self.assertEqual(json.loads(index.read_bytes()), expected)
        self.assertEqual(resumed.append("notes", {}, "role:alpha", id=message["id"],
                                        refs=[first["id"]]), message)
        self.assertEqual(json.loads(index.read_bytes()), expected)
        self.assertEqual(resumed.append("notes", {}, "role:alpha")["seq"], 3)

    def test_conflicting_reference_pointer_refuses_before_publishing(self):
        target = self.store.append("checks", {}, "host", now=NOW)
        index = self.root / "queues" / "refs" / target["id"] / "to.json"
        pointer = {"id": "e" * 32, "queue": "tasks", "seq": 1, "author": "role:alpha"}
        for conflict in ({"id": "f" * 32}, {"queue": "notes"}, {"seq": 2}, {"seq": True},
                         {"author": "role:beta"}, {"author": None}):
            with self.subTest(conflict=conflict):
                data = canonical([{**pointer, **conflict}])
                atomic_write(index, data)
                with self.assertRaisesRegex(Denied, "Conflicting reference pointer"):
                    self.store.append("tasks", BODY, "role:alpha", id=pointer["id"],
                                      refs=[target["id"]], now=NOW)
                self.assertEqual(index.read_bytes(), data)
                self.assertFalse((self.root / "queues" / "intent.json").exists())
                self.assertEqual(self.store.read("tasks", "role:alpha", now=NOW)["head"], 0)

    def test_append_credits_due_author_only(self):
        own = self.store.append("tasks", BODY, "role:alpha", now=NOW)
        seq = own["seq"]
        self.assertTrue(self.store.delivered("tasks", seq, "role:alpha"))
        self.assertEqual(self.store._delivery("tasks", seq, "role:alpha"),
                         {"unit": "append", "at": NOW})
        self.assertFalse(self.store.delivered("tasks", seq, "role:beta"))
        delayed = self.store.append("tasks", BODY, "role:alpha", now=NOW, deliver_at=LATER)
        self.assertFalse(self.store.delivered("tasks", delayed["seq"], "role:alpha"))
        self.assertEqual(self.store.record_delivery("tasks", delayed["seq"], "role:alpha",
                                                   "read", now=LATER),
                         {"unit": "read", "at": LATER})
        self.assertTrue(self.store.delivered("tasks", delayed["seq"], "role:alpha"))

    def test_handed_records_future_delivery_but_normal_path_still_refuses(self):
        """The handoff opt-in credits a serialized body; eligibility keeps the deadline."""
        future = self.store.append("tasks", BODY, "operator", now=NOW, deliver_at=LATER)
        with self.assertRaises(Denied):
            self.store.record_delivery("tasks", future["seq"], "role:alpha", "read", now=NOW)
        self.assertFalse(self.store.delivered("tasks", future["seq"], "role:alpha"))
        # Only the handoff path may cross the deadline, and only for a body the reader got.
        self.store.record_delivery("tasks", future["seq"], "role:alpha", "opening",
                                   now=NOW, handed=True)
        self.assertTrue(self.store.delivered("tasks", future["seq"], "role:alpha"))
        # Exact deadline still governs wake: not due before LATER, no wake after delivery.
        self.assertFalse(self.store.due("tasks", "role:alpha", now=NOW))
        self.assertFalse(self.store.due("tasks", "role:alpha", now=LATER))

    def test_record_delivery_is_idempotent_and_validated(self):
        message = self.store.append("tasks", BODY, "operator", now=NOW)
        seq = message["seq"]
        first = self.store.record_delivery("tasks", seq, "role:alpha", "first", now=NOW)
        second = self.store.record_delivery("tasks", seq, "role:alpha", "second", now=LATER)
        self.assertEqual((first, second), ({"unit": "first", "at": NOW}, first))
        self.assertEqual(self.store._delivery("tasks", seq, "role:alpha"), first)
        self.assertTrue(self.store.delivered("tasks", seq, "role:alpha"))
        future = self.store.append("tasks", BODY, "operator", now=NOW, deliver_at=LATER)
        bad = [
            ("tasks", 0, "role:alpha", "read"),
            ("tasks", seq + 2, "role:alpha", "read"),  # beyond head
            ("tasks", future["seq"], "role:alpha", "read"),  # not due yet
            ("notes", 1, "role:beta", "read"),  # no read grant
            ("tasks", seq, "role:alpha", "x" * 129),
            ("tasks", seq, "role:alpha", "bad\x00"),
            ("tasks", seq, "role:alpha", 3),
        ]
        for queue, number, actor, unit in bad:
            with self.subTest(case=bad.index((queue, number, actor, unit))), \
                    self.assertRaises(Denied):
                self.store.record_delivery(queue, number, actor, unit, now=NOW)
        for queue, number, actor in (("tasks", 0, "role:alpha"),
                                     ("tasks", "1", "role:alpha"),
                                     ("notes", 1, "role:beta")):
            with self.subTest(seq=number, actor=actor), self.assertRaises(Denied):
                self.store.delivered(queue, number, actor)

    def test_malformed_delivery_record_fails_closed(self):
        message = self.store.append("notes", {}, "role:alpha", now=NOW)
        seq, actor = message["seq"], "operator"
        self.assertFalse(self.store.delivered("notes", seq, actor))
        path = self.root / "queues" / "notes" / "delivery" / f"{seq:020d}" / "operator.json"
        for payload in ({"unit": "read"},  # missing key
                        {"unit": "read", "at": "2026-01-01T00:00:00"},  # naive
                        {"unit": "read", "at": NOW, "extra": 1},
                        {"unit": "x" * 129, "at": NOW}):
            atomic_write(path, canonical(payload))
            with self.subTest(payload=str(payload)[:40]), self.assertRaises(Denied):
                self.store.delivered("notes", seq, actor)
            with self.assertRaises(Denied):
                self.store.record_delivery("notes", seq, actor, "other", now=NOW)
        path.unlink()
        self.assertFalse(self.store.delivered("notes", seq, actor))

    def test_removing_a_message_removes_its_delivery_facts(self):
        old = self.store.append("notes", {}, "role:alpha", now=OLD)
        directory = self.root / "queues" / "notes" / "delivery" / f"{old['seq']:020d}"
        self.assertTrue(directory.is_dir())
        self.deliver(self.store, "notes", old, now=NOW)
        self.store.read("notes", "role:alpha", now=NOW)
        self.assertFalse(directory.exists())  # age retention
        self.assertFalse(self.store.delivered("notes", old["seq"], "role:alpha"))
        self.store.read("notes", "role:alpha", now=NOW)
        self.store.append("notes", {}, "role:alpha", now=NOW)
        self.assertFalse(directory.exists())  # never recreated

        raw = copy.deepcopy(DECLARATIONS)
        raw["events"] = {"write": ["host"], "read": ["role:*", "operator"], "retain_last": 1}
        root = self.root / "counted-facts"
        store = QueueStore(root, parse_queues(raw))
        first = store.append("events", {"n": 1}, "host", now=NOW)
        store.record_delivery("events", first["seq"], "role:alpha", "read", now=NOW)
        first_dir = root / "queues" / "events" / "delivery" / f"{first['seq']:020d}"
        second = store.append("events", {"n": 2}, "host", now=NOW)
        self.assertFalse(first_dir.exists())  # count retention
        self.assertTrue((root / "queues" / "events" / "messages"
                         / f"{second['seq']:020d}.json").exists())
        store.append("events", {"n": 3}, "host", now=NOW)
        self.assertFalse(first_dir.exists())

        pinned = store.append("events", {"n": 4}, "host", now=NOW)
        store.record_delivery("events", pinned["seq"], "role:alpha", "read", now=NOW)
        pinned_dir = root / "queues" / "events" / "delivery" / f"{pinned['seq']:020d}"
        referrer = store.append("notes", {}, "role:alpha", now=OLD, refs=[pinned["id"]])
        store.append("events", {"n": 5}, "host", now=NOW)
        self.assertTrue(pinned_dir.exists())  # held by the live ref
        self.deliver(store, "notes", referrer, now=NOW)
        store.read("notes", "role:alpha", now=NOW)
        self.assertFalse((root / "queues" / "events" / "messages"
                          / f"{pinned['seq']:020d}.json").exists())
        self.assertFalse(pinned_dir.exists())  # last ref removed it
        store.append("events", {"n": 6}, "host", now=NOW)
        store.read("events", "role:alpha", now=NOW)
        self.assertFalse(pinned_dir.exists())

    def test_generated_id_pointers_retire_with_count_retained_messages(self):
        """Whole retained storage stays bounded, not just the message bodies."""
        raw = copy.deepcopy(DECLARATIONS)
        raw["events"] = {"write": ["host"], "read": ["operator"], "retain_last": 1}
        root = self.root / "generated-pointers"
        store = QueueStore(root, parse_queues(raw))
        bodies = lambda: len(list((root / "queues" / "events" / "messages").glob("*.json")))
        pointers = lambda: len(list((root / "queues" / "ids").glob("*.json")))
        appended = 0
        for total in (20, 200):
            while appended < total:
                store.append("events", {"n": 1}, "host", now=NOW)
                appended += 1
            # Both the bodies and the generated-id pointers are bounded at the
            # retention count, even though hundreds of messages were appended.
            self.assertEqual(bodies(), 1)
            self.assertEqual(pointers(), 1)

    def test_caller_id_tombstone_survives_removal_and_blocks_reuse(self):
        """Explicit ids keep their idempotency tombstone after pruning."""
        raw = copy.deepcopy(DECLARATIONS)
        raw["events"] = {"write": ["host"], "read": ["operator"], "retain_last": 1}
        root = self.root / "caller-tombstone"
        store = QueueStore(root, parse_queues(raw))
        explicit = "a" * 32
        made = store.append("events", {"n": 1}, "host", id=explicit, now=NOW)
        store.append("events", {"n": 2}, "host", now=NOW)  # prune the first
        self.assertFalse((root / "queues" / "events" / "messages"
                          / f"{made['seq']:020d}.json").exists())
        pointer = root / "queues" / "ids" / (explicit + ".json")
        self.assertTrue(pointer.exists())
        self.assertNotIn("id_generated", json.loads(pointer.read_text(encoding="utf-8")))
        self.assertEqual(store.append("events", {"n": 1}, "host", id=explicit, now=NOW),
                         {"id": explicit, "queue": "events", "seq": made["seq"],
                          "operation": 1, "kind": "append", "at": NOW})
        with self.assertRaisesRegex(Denied, "different content"):
            store.append("events", {"n": 2}, "host", id=explicit, now=NOW)

    def test_generated_target_pointer_is_kept_while_referrer_is_live(self):
        """A generated-id pointer of a still-referenced message is preserved."""
        raw = copy.deepcopy(DECLARATIONS)
        raw["events"] = {"write": ["host"], "read": ["role:alpha", "operator"],
                         "retain_last": 1}
        root = self.root / "live-ref-pointer"
        store = QueueStore(root, parse_queues(raw))
        target = store.append("events", {"n": 1}, "host", now=NOW)
        pointer = root / "queues" / "ids" / (target["id"] + ".json")
        self.assertTrue(json.loads(pointer.read_text(encoding="utf-8")).get("id_generated"))
        referrer = store.append("notes", {}, "role:alpha", now=OLD, refs=[target["id"]])
        store.append("events", {"n": 2}, "host", now=NOW)  # first held by live ref
        self.assertTrue(pointer.exists())  # live referenced message keeps its pointer
        self.deliver(store, "notes", referrer, now=NOW)
        store.read("notes", "role:alpha", now=NOW)  # last ref goes -> target removed
        self.assertFalse((root / "queues" / "events" / "messages"
                          / f"{target['seq']:020d}.json").exists())
        self.assertFalse(pointer.exists())  # now no live referrer: pointer retires
        self.assertFalse((root / "queues" / "refs" / target["id"] / "to.json").exists())

    def test_generated_id_marker_survives_crash_recovery(self):
        """A recovered generated-id message still retires its pointer."""
        raw = copy.deepcopy(DECLARATIONS)
        raw["events"] = {"write": ["host"], "read": ["operator"], "retain_last": 1}
        root = self.root / "recovery-pointer"
        store = QueueStore(root, parse_queues(raw))
        recovered = {"queue": "events", "seq": 1, "id": "b" * 32, "author": "host",
                     "at": NOW, "deliver_at": None, "refs": [], "body": {"n": 1}}
        atomic_write(root / "queues" / "intent.json",
                     canonical({"message": recovered, "id_generated": True}))
        resumed = QueueStore(root, parse_queues(raw))
        resumed.append("events", {"n": 2}, "host", now=NOW)  # triggers recovery + prune
        self.assertFalse((root / "queues" / "ids" / ("b" * 32 + ".json")).exists())

    def test_interrupted_generated_pointer_is_reconciled_after_reopen(self):
        """A fault after the body unlink leaves an intent that retention finishes."""
        root = self.root / "retire-recovery"
        store = QueueStore(root, self.queues)
        ids = root / "queues" / "ids"
        retire = retirement_bucket(root)

        # Old enough for body retention, but still inside the operation window.
        caller = store.append("notes", {}, "host", id="c" * 32, now="2025-12-30T00:00:00Z")
        self.deliver(store, "notes", caller, now=NOW)
        store.read("notes", "role:alpha", now=NOW)  # age retention prunes the caller id
        caller_pointer = ids / (caller["id"] + ".json")
        self.assertTrue(caller_pointer.exists())
        self.assertNotIn("id_generated", json.loads(caller_pointer.read_text(encoding="utf-8")))
        self.assertFalse((retire / (caller["id"] + ".json")).exists())  # no orphan intent

        target = store.append("notes", {}, "host", now=OLD)
        self.deliver(store, "notes", target, now=NOW)
        victim = store.append("notes", {}, "role:alpha", now=OLD, refs=[target["id"]])
        caller_victim = store.append("notes", {}, "role:alpha", id="e" * 32, now=OLD,
                                     refs=[target["id"]])
        live = store.append("notes", {}, "host", now=NOW)  # not due for removal
        self.deliver(store, "notes", victim, now=NOW)
        self.deliver(store, "notes", caller_victim, now=NOW)
        self.assertEqual(sorted(entry["id"] for entry in store._refs_to(target["id"])),
                         sorted([victim["id"], caller_victim["id"]]))
        victim_pointer = ids / (victim["id"] + ".json")
        caller_victim_pointer = ids / (caller_victim["id"] + ".json")
        target_pointer = ids / (target["id"] + ".json")
        live_pointer = ids / (live["id"] + ".json")
        victim_body = root / "queues" / "notes" / "messages" / f"{victim['seq']:020d}.json"
        victim_facts = root / "queues" / "notes" / "delivery" / f"{victim['seq']:020d}"
        caller_victim_body = (root / "queues" / "notes" / "messages"
                              / f"{caller_victim['seq']:020d}.json")
        caller_victim_facts = (root / "queues" / "notes" / "delivery"
                               / f"{caller_victim['seq']:020d}")
        target_body = root / "queues" / "notes" / "messages" / f"{target['seq']:020d}.json"
        skip = root / "queues" / "notes" / "skip" / "role_alpha.json"

        real_remove = store._remove_delivery

        def fail_once(queue, seq):
            if seq == victim["seq"]:
                raise OSError("injected delivery failure")
            real_remove(queue, seq)

        with patch.object(store, "_remove_delivery", side_effect=fail_once):
            with self.assertRaisesRegex(OSError, "injected"):
                store.append("notes", {}, "host", now=NOW)

        intent = retire / (victim["id"] + ".json")
        self.assertFalse(victim_body.exists())
        self.assertTrue(victim_facts.is_dir())  # interrupted dependent cleanup
        self.assertTrue(victim_pointer.exists())
        self.assertEqual(json.loads(intent.read_text(encoding="utf-8")),
                         {"id": victim["id"], "queue": "notes", "seq": victim["seq"],
                          "id_generated": True, "refs": [target["id"]], "pruned": True})
        # The outgoing ref is still a phantom: the target still lists the victim.
        self.assertIn(victim["id"], [entry["id"] for entry in store._refs_to(target["id"])])
        self.assertTrue(caller_victim_body.exists())  # later referrer not yet reached
        self.assertTrue(target_body.exists())  # blocked by the live referrers

        resumed = QueueStore(root, self.queues)
        real_second = resumed._remove_delivery

        def fail_caller(queue, seq):
            if seq == caller_victim["seq"]:
                raise OSError("injected caller failure")
            real_second(queue, seq)

        with patch.object(resumed, "_remove_delivery", side_effect=fail_caller):
            with self.assertRaisesRegex(OSError, "injected caller"):
                resumed.append("notes", {}, "host", now=NOW)
        caller_intent = resumed._retire_path(caller_victim["id"])
        self.assertFalse(caller_victim_body.exists())
        self.assertTrue(caller_victim_facts.is_dir())  # interrupted caller cleanup
        self.assertEqual(json.loads(caller_intent.read_text(encoding="utf-8")),
                         {"id": caller_victim["id"], "queue": "notes",
                          "seq": caller_victim["seq"], "id_generated": False,
                          "refs": [target["id"]], "pruned": True})
        # The generated victim finished: its phantom is gone, but the target is
        # still blocked by the interrupted caller referrer.
        self.assertNotIn(victim["id"], [entry["id"] for entry in resumed._refs_to(target["id"])])
        self.assertIn(caller_victim["id"],
                      [entry["id"] for entry in resumed._refs_to(target["id"])])
        self.assertFalse(victim_pointer.exists())
        self.assertFalse(intent.exists())
        self.assertFalse(victim_facts.exists())
        self.assertTrue(caller_victim_pointer.exists())  # tombstone stays reserved

        reopened = QueueStore(root, self.queues)
        reopened.append("notes", {}, "host", now=NOW)  # reopen + append runs retention
        self.assertFalse(reopened._retire_pending(caller_victim["id"]))
        self.assertTrue(caller_victim_pointer.exists())  # caller tombstone survives
        self.assertFalse(caller_victim_facts.exists())
        # No phantom ref remains for either removed referrer.
        self.assertEqual(reopened._refs_to(target["id"]), [])
        self.assertFalse((root / "queues" / "refs" / (target["id"] + ".json")).exists()
                         and [entry for entry in reopened._refs_to(target["id"])
                              if entry.get("id") in (victim["id"], caller_victim["id"])])
        # The fully delivered target is removable once the last phantom is gone.
        self.assertFalse(target_body.exists())
        with self.assertRaises(Denied):
            reopened.message(target["id"], "role:alpha", now=NOW)
        self.assertFalse(target_pointer.exists())  # generated target pointer retires
        self.assertFalse(reopened._retire_pending(target["id"]))
        reopened._reconcile_retirements()  # repeated passes leave no phantom or orphan
        self.assertEqual(reopened._refs_to(target["id"]), [])
        self.assertEqual(list(retire.glob("*.json")), [])
        self.assertTrue(caller_pointer.exists())  # caller tombstone survives
        self.assertTrue(live_pointer.exists())  # pointer to a live message survives
        self.assertTrue((root / "queues" / "notes" / "messages"
                         / f"{live['seq']:020d}.json").exists())
        self.assertEqual(reopened.message(live["id"], "role:alpha"), live)

    def test_retirement_buckets_avoid_queue_names_and_replay_legacy_intents(self):
        root = self.root / "retire-queue-name"
        declarations = {**DECLARATIONS, "retire": {"write": ["host"], "read": ["host", "role:alpha"]}}
        store = QueueStore(root, parse_queues(declarations))
        for bucket in queue_module._RETIRE_BUCKETS:
            with self.subTest(bucket=bucket), self.assertRaises(ConfigError):
                parse_queues({bucket: {"write": ["host"], "read": ["host"]}})
        retire_message = store.append("retire", {}, "host", now=NOW)
        store.record_prompt_notice(
            "retire", retire_message["seq"], "role:alpha", "unit-retire",
            id=retire_message["id"],
            body_digest=digest(canonical(retire_message["body"])),
            refs_digest=digest(canonical(retire_message["refs"])), now=NOW)
        retire_notice = store._notice_path("retire", retire_message["seq"], "role:alpha")
        self.assertTrue(retire_notice.exists())
        note = store.append("notes", {}, "host", now=NOW)
        unrelated = store.append("notes", {}, "host", now=NOW)
        self.assertEqual(store.message(retire_message["id"], "host"), retire_message)
        self.assertEqual(store.message(note["id"], "role:alpha"), note)
        self.assertEqual(store.message(unrelated["id"], "role:alpha"), unrelated)

        with (patch.object(store, "_finish_retirement", side_effect=OSError("interrupt retirement")),
              self.assertRaisesRegex(OSError, "interrupt retirement")):
            store._remove_message("notes", note["seq"], note)
        intent = store._retire_path(note["id"])
        legacy = root / "queues" / "retire" / f"{note['id']}.json"
        if intent != legacy:
            legacy.write_bytes(intent.read_bytes())
            intent.unlink()
        self.assertTrue(legacy.exists())

        self.assertEqual(store._reconcile_retirements(limit=1), 1)
        self.assertFalse(store._retire_pending(note["id"]))
        self.assertEqual(store.message(retire_message["id"], "host"), retire_message)
        self.assertTrue(retire_notice.exists())
        self.assertEqual(store.message(unrelated["id"], "role:alpha"), unrelated)
        self.assertFalse((root / "queues" / "notes" / "messages"
                          / f"{note['seq']:020d}.json").exists())
        self.assertTrue((root / "queues" / "retire" / "messages"
                         / f"{retire_message['seq']:020d}.json").exists())

        unresolved = "f" * 32
        atomic_write(root / "queues" / "ids" / f"{unresolved}.json", canonical({
            "queue": "notes", "seq": 99, "id_generated": True,
        }))
        old_intent = legacy.parent / f"{unresolved}.json"
        atomic_write(old_intent, canonical({
            "id": unresolved, "queue": "notes", "seq": 98,
            "id_generated": True, "refs": [],
        }))
        self.assertEqual(store._reconcile_retirements(limit=1), 1)
        self.assertFalse(old_intent.exists())
        copies = [retirement_bucket(root, phase) / old_intent.name for phase in (0, 1)
                  if (retirement_bucket(root, phase) / old_intent.name).exists()]
        self.assertEqual(len(copies), 1)
        self.assertEqual(copies[0].read_bytes(), canonical({
            "id": unresolved, "queue": "notes", "seq": 98,
            "id_generated": True, "refs": [],
        }))
        self.assertTrue(store._retire_pending(unresolved))
        self.assertEqual(store.message(retire_message["id"], "host"), retire_message)
        self.assertEqual(store.message(unrelated["id"], "role:alpha"), unrelated)

    def test_legacy_discovery_bounds_public_work_and_preserves_queue_state(self):
        root = self.root / "retire-legacy-bounded"
        declarations = {
            **DECLARATIONS,
            "notes": {**DECLARATIONS["notes"], "remove": ["host"]},
            "retire": {"write": ["host"], "read": ["host"]},
        }
        store = QueueStore(root, parse_queues(declarations))
        retired = store.append("retire", {}, "host", id="9" * 32, now=NOW)
        unrelated = store.append("notes", {}, "host", id="1" * 32, now=NOW)
        legacy_target = store.append("notes", {}, "host", id="f" * 32, now=NOW)
        active_target = store.append("notes", {}, "host", id="e" * 32, now=NOW)
        unrelated_pointer = store._id_pointer(unrelated["id"])

        for message in (legacy_target, active_target):
            with (patch.object(store, "_finish_retirement",
                               side_effect=OSError("interrupt retirement")),
                  self.assertRaisesRegex(OSError, "interrupt retirement")):
                store._remove_message("notes", message["seq"], message)

        legacy = root / "queues" / "retire"
        intent = store._retire_path(legacy_target["id"])
        legacy_intent = legacy / intent.name
        legacy_intent.write_bytes(intent.read_bytes())
        intent.unlink()
        noise = {f"!unrecognized-{number:02d}": f"evidence {number}".encode()
                 for number in range(12)}
        evidence = root / "queues" / "retire-conflicts.d"
        evidence.mkdir(parents=True, exist_ok=True)
        collision = next(iter(noise))
        (evidence / collision).write_bytes(b"older evidence")
        for name, raw in noise.items():
            (legacy / name).write_bytes(raw)

        examined = []
        with (stable_retirement_entries(root, examined),
              patch.object(queue_module, "MAX_RETIRE_RECONCILE", 8)):
            for number in range(len(noise) + 1):
                examined.clear()
                store.append("notes", {}, "host", id=f"{1000 + number:032x}", now=NOW)
                # One legacy entry and the active intent are the only work
                # entries; the eligible legacy intent is reached after the
                # unrelated evidence has been moved out of the scan root.
                self.assertLessEqual(len(examined), len(queue_module._QUEUE_ROOT_ENTRIES) + 2,
                                     examined)
                if number == 0:
                    self.assertFalse(store._retire_pending(active_target["id"]))
                    self.assertTrue(store._retire_pending(legacy_target["id"]))
                if not store._retire_pending(legacy_target["id"]):
                    break
            else:
                self.fail("eligible legacy retirement did not progress past unknown entries")

        self.assertFalse(legacy_intent.exists())
        self.assertFalse(store._retire_pending(legacy_target["id"]))
        self.assertIsNone(store._message("notes", legacy_target["seq"]))
        self.assertIsNone(store._message("notes", active_target["seq"]))
        self.assertEqual(store._message("notes", unrelated["seq"])["id"], unrelated["id"])
        self.assertEqual(store._id_pointer(unrelated["id"]), unrelated_pointer)
        self.assertEqual(store._message("retire", retired["seq"])["id"], retired["id"])
        self.assertEqual((evidence / collision).read_bytes(), b"older evidence")
        for name, raw in noise.items():
            if name == collision:
                copies = [path for path in evidence.rglob(name)
                          if path.is_file() and path.parent != evidence]
                self.assertEqual((evidence / name).read_bytes(), b"older evidence")
                self.assertEqual(len(copies), 1)
                self.assertEqual(copies[0].read_bytes(), raw)
            else:
                self.assertEqual((evidence / name).read_bytes(), raw)

    def test_malformed_legacy_entry_does_not_starve_later_intent_after_reopen(self):
        root = self.root / "retire-malformed-prefix"
        declarations = {**DECLARATIONS,
                        "retire": {"write": ["host"], "read": ["host"]}}
        queues = parse_queues(declarations)
        store = QueueStore(root, queues)
        store.append("retire", {}, "host", id="9" * 32, now=NOW)
        malformed = store.append("notes", {}, "host", id="a" * 32, now=NOW)
        target = store.append("notes", {}, "host", id="b" * 32, now=NOW)
        malformed_pointer = store._id_pointer(malformed["id"])
        with (patch.object(store, "_finish_retirement",
                           side_effect=OSError("interrupt retirement")),
              self.assertRaisesRegex(OSError, "interrupt retirement")):
            store._remove_message("notes", target["seq"], target)

        legacy = root / "queues" / "retire"
        active_intent = store._retire_path(target["id"])
        legacy_intent = legacy / active_intent.name
        legacy_intent.write_bytes(active_intent.read_bytes())
        active_intent.unlink()
        malformed_path = legacy / f"{malformed['id']}.json"
        malformed_bytes = b"not a retirement intent"
        malformed_path.write_bytes(malformed_bytes)

        for expected_name in (malformed_path.name, legacy_intent.name):
            store = QueueStore(root, queues)  # recovery must survive a reopen
            examined = []
            with stable_retirement_entries(root, examined):
                self.assertEqual(store._reconcile_retirements(limit=1), 1)
            self.assertEqual(examined, [expected_name])
            if expected_name == malformed_path.name:
                self.assertFalse(malformed_path.exists())
                self.assertEqual((root / "queues" / "retire-conflicts.d"
                                  / malformed_path.name).read_bytes(), malformed_bytes)
                self.assertEqual(store._message("notes", malformed["seq"])["id"],
                                 malformed["id"])
                self.assertEqual(store._id_pointer(malformed["id"]), malformed_pointer)
                self.assertTrue(legacy_intent.exists())
            else:
                self.assertFalse(legacy_intent.exists())
                self.assertFalse(store._retire_pending(target["id"]))
                self.assertIsNone(store._message("notes", target["seq"]))

    def test_retirement_reconciliation_cleans_staging_names_before_bounded_intents(self):
        root = self.root / "retire-staging"
        store = QueueStore(root, self.queues)
        message = store.append("notes", {}, "host", now=NOW)
        finish = store._finish_retirement
        with patch.object(store, "_finish_retirement", side_effect=OSError("interrupt cleanup")):
            with self.assertRaisesRegex(OSError, "interrupt cleanup"):
                store._remove_message("notes", message["seq"], message)
        retire = retirement_bucket(root)
        intent = retire / (message["id"] + ".json")
        self.assertTrue(intent.exists())
        staging = [retire / f"{queue_module.ATOMIC_WRITE_TEMP_PREFIX}{number:04d}"
                   for number in range(128)]
        for path in staging:
            path.write_bytes(b"abandoned staging file")

        with (stable_retirement_entries(root),
              patch.object(store, "_finish_retirement", wraps=finish) as reconcile):
            # Each pass sees the same stable enumeration order; the bounded
            # batch deletes staging artifacts, then reaches the real intent.
            for _ in range(64):
                self.assertEqual(store._reconcile_retirements(limit=2), 2)
            self.assertEqual(store._reconcile_retirements(limit=2), 1)
            reconcile.assert_called_once()
        self.assertFalse(intent.exists())
        self.assertTrue(all(not path.exists() for path in staging))

    def test_retirement_reconciliation_rotates_blocked_entries_across_reopen(self):
        root = self.root / "retire-rotation"
        store = QueueStore(root, self.queues)
        queues = root / "queues"
        live, mismatch, corrupt, eligible, last = (letter * 32 for letter in "abcde")
        message = store.append("notes", {}, "host", id=live, now=NOW)
        ids = (live, mismatch, corrupt, eligible, last)
        for seq, message_id in enumerate(ids, 1):
            atomic_write(retirement_bucket(root) / f"{message_id}.json", canonical({
                "id": message_id, "queue": "notes", "seq": seq, "refs": [],
                "id_generated": message_id != live, "pruned": message_id == live,
            }))
            if message_id != live:
                atomic_write(queues / "ids" / f"{message_id}.json", b"not json" if message_id == corrupt
                             else canonical({"queue": "notes", "seq": 99 if message_id == mismatch else seq,
                                             "id_generated": True}))

        rename = queue_module.rename_exclusive

        def interrupt(source, destination):
            rename(source, destination)
            raise OSError("after rotation, before directory sync")

        examined = []
        with stable_retirement_entries(root, examined):
            with (patch.object(queue_module, "rename_exclusive", side_effect=interrupt),
                  self.assertRaisesRegex(OSError, "after rotation")):
                store._reconcile_retirements(limit=1)
            self.assertEqual(examined, [f"{live}.json"])
            for message_id in ids[1:]:
                # In-memory progress would revisit the deferred live intent
                # first on reopen. Exactly one entry must be consumed per call.
                store = QueueStore(root, self.queues)
                examined.clear()
                self.assertEqual(store._reconcile_retirements(limit=1), 1)
                self.assertEqual(examined, [f"{message_id}.json"])
                self.assertEqual((queues / "ids" / f"{message_id}.json").exists(),
                                 message_id in (mismatch, corrupt))
            self.assertEqual(store._message("notes", message["seq"]), message)
            for message_id in (live, mismatch, corrupt):
                self.assertEqual(store._retire_path(message_id).parent.name, queue_module._RETIRE_BUCKETS[0])
            self.assertFalse(store._retire_pending(eligible))
            self.assertFalse(store._retire_pending(last))

            # Once the unsafe pointer is repaired, replay removes the intent
            # directly from the other bucket without consuming the live one.
            atomic_write(queues / "ids" / f"{mismatch}.json", canonical({
                "queue": "notes", "seq": 2, "id_generated": True,
            }))
            for message_id in (live, mismatch):
                examined.clear()
                self.assertEqual(store._reconcile_retirements(limit=1), 1)
                self.assertEqual(examined, [f"{message_id}.json"])
            self.assertFalse(store._retire_pending(mismatch))
            self.assertFalse((queues / "ids" / f"{mismatch}.json").exists())
            self.assertTrue(store._retire_pending(live))
            self.assertEqual(store._message("notes", message["seq"]), message)

    def test_retirement_rotation_does_not_license_a_duplicate_intent(self):
        root = self.root / "retire-conflict"
        store = QueueStore(root, self.queues)
        queues = root / "queues"
        phase = queues / "retire-phase.bin"
        duplicate, eligible = "a" * 32, "b" * 32
        for seq, message_id in enumerate((duplicate, eligible), 1):
            atomic_write(queues / "ids" / f"{message_id}.json", canonical({
                "queue": "notes", "seq": seq, "id_generated": True,
            }))
            atomic_write(retirement_bucket(root) / f"{message_id}.json", canonical({
                "id": message_id, "queue": "notes", "seq": seq, "id_generated": True, "refs": [],
            }))
        legacy = retirement_bucket(root) / f"{duplicate}.json"
        original = legacy.read_bytes()
        alternate = retirement_bucket(root, 0) / legacy.name
        atomic_write(alternate, original)
        atomic_write(phase, b"invalid")
        with self.assertRaisesRegex(Denied, "Corrupt retirement phase"):
            store._reconcile_retirements(limit=1)
        self.assertTrue(store._retire_pending(eligible))
        self.assertTrue((queues / "ids" / f"{eligible}.json").exists())
        atomic_write(phase, b"")

        examined: list[str] = []
        with stable_retirement_entries(root, examined):
            # Every pass examines at most one entry and returns that bounded
            # work count, even with a duplicate head before the valid intent.
            for _ in range(3):
                examined.clear()
                self.assertEqual(store._reconcile_retirements(limit=1), 1)
                self.assertLessEqual(len(examined), 1)
        self.assertFalse(store._retire_pending(eligible))
        self.assertFalse((queues / "ids" / f"{eligible}.json").exists())
        self.assertTrue((queues / "ids" / f"{duplicate}.json").exists())
        # Both scan buckets are drained; the stable marker plus unique
        # evidence preserve every frozen copy without overwriting.
        self.assertFalse((retirement_bucket(root) / f"{duplicate}.json").exists())
        self.assertFalse((retirement_bucket(root, 0) / f"{duplicate}.json").exists())
        conflicts = queues / "retire-conflicts.d"
        self.assertEqual((conflicts / f"{duplicate}.json").read_bytes(), original)
        evidence = sorted(conflicts.glob(f"{duplicate}.evidence-*.json"))
        self.assertTrue(evidence)
        for path in evidence:
            self.assertEqual(path.read_bytes(), original)
        self.assertTrue(store._retire_pending(duplicate))
        with self.assertRaisesRegex(Denied, "Conflicting retirement intents"):
            store._retire_path(duplicate)
        with self.assertRaisesRegex(Denied, "Conflicting retirement intents"):
            store._write_retire_intent(duplicate, "notes", 1, True, [], pruned=False, replaces=None)
        # Drained buckets stay drained; a further pass examines nothing.
        with stable_retirement_entries(root, examined):
            examined.clear()
            self.assertEqual(store._reconcile_retirements(limit=1), 0)
            self.assertEqual(examined, [])

    def test_retirement_quarantine_is_fair_and_respects_the_scan_budget(self):
        root = self.root / "retire-triple"
        store = QueueStore(root, self.queues)
        queues = root / "queues"
        phase = queues / "retire-phase.bin"
        frozen = ("a" * 32, "b" * 32)
        eligible = "c" * 32
        original = {}
        for seq, message_id in enumerate((*frozen, eligible), 1):
            atomic_write(queues / "ids" / f"{message_id}.json", canonical({
                "queue": "notes", "seq": seq, "id_generated": True,
            }))
            body = canonical({
                "id": message_id, "queue": "notes", "seq": seq,
                "id_generated": True, "refs": [],
            })
            atomic_write(retirement_bucket(root) / f"{message_id}.json", body)
            if message_id in frozen:
                original[message_id] = body
                atomic_write(retirement_bucket(root, 0) / f"{message_id}.json", body)
                atomic_write(queues / "retire-conflicts.d" / f"{message_id}.json", body)
        atomic_write(phase, b"")
        examined = []
        with stable_retirement_entries(root, examined):
            for expected in (*frozen, eligible, *frozen):
                examined.clear()
                self.assertEqual(store._reconcile_retirements(limit=1), 1)
                self.assertEqual(examined, [f"{expected}.json"])
        self.assertFalse(store._retire_pending(eligible))
        self.assertFalse((queues / "ids" / f"{eligible}.json").exists())
        for message_id in frozen:
            self.assertTrue(store._retire_pending(message_id))
            self.assertTrue((queues / "ids" / f"{message_id}.json").exists())
            with self.assertRaisesRegex(Denied, "Conflicting retirement intents"):
                store._retire_path(message_id)
            copies = sorted((queues / "retire-conflicts.d").glob(message_id + "*"))
            self.assertEqual(len(copies), 3)
            self.assertEqual({path.read_bytes() for path in copies}, {original[message_id]})
        reopened = QueueStore(root, self.queues)
        with stable_retirement_entries(root, examined):
            self.assertEqual(reopened._reconcile_retirements(limit=1), 0)
        for message_id in frozen:
            copies = sorted((queues / "retire-conflicts.d").glob(message_id + "*"))
            self.assertEqual(len(copies), 3)
            self.assertEqual({path.read_bytes() for path in copies}, {original[message_id]})

    def test_explicit_removal_retries_an_interrupted_prune_in_the_other_bucket(self):
        queues = parse_queues({**DECLARATIONS, "notes": {**DECLARATIONS["notes"], "remove": ["host"]}})
        store = QueueStore(self.root, queues)
        message = store.append("notes", {}, "host", now=NOW)
        message_id, seq = message["id"], message["seq"]
        with (patch.object(store, "_record_pruned", side_effect=OSError("before marker")),
              self.assertRaisesRegex(OSError, "before marker")):
            store._remove_message("notes", seq, message)
        self.assertEqual(store._reconcile_retirements(limit=1), 1)
        self.assertEqual(store._retire_path(message_id).parent.name, queue_module._RETIRE_BUCKETS[0])
        store = QueueStore(self.root, queues)
        store.remove(message_id, "host", now=NOW)
        self.assertFalse(store._retire_pending(message_id))
        self.assertIsNone(store._message("notes", seq))
        self.assertEqual(store._removed("notes", seq)["id"], message_id)

    def test_retirement_reconciliation_is_bounded_and_idempotent(self):
        root = self.root / "retire-bounded"
        store = QueueStore(root, self.queues)
        pointers, retire = root / "queues" / "ids", retirement_bucket(root)
        ids = ("a" * 32, "b" * 32)
        for message_id, seq in zip(ids, (1, 2)):
            atomic_write(pointers / (message_id + ".json"),
                         canonical({"queue": "notes", "seq": seq, "id_generated": True}))
            atomic_write(retire / (message_id + ".json"),
                         canonical({"id": message_id, "queue": "notes", "seq": seq,
                                    "id_generated": True, "refs": []}))
        with patch("mizu.kernel.queues.MAX_RETIRE_RECONCILE", 1):
            self.assertEqual(store._reconcile_retirements(limit=50), 1)
            self.assertEqual(len(list(retire.glob("*.json"))), 1)
            self.assertEqual(sum((pointers / (item + ".json")).exists() for item in ids), 1)
            self.assertEqual(store._reconcile_retirements(), 1)  # the other intent is next
        self.assertEqual(list(retire.glob("*.json")), [])
        for message_id in ids:
            self.assertFalse((pointers / (message_id + ".json")).exists())
        store._reconcile_retirements()  # a completed reconciliation changes nothing
        self.assertEqual(list(retire.glob("*.json")), [])

        # A crash after the pointer unlink but before the intent unlink is a
        # no-op completion: no pointer to remove, but the intent still expires.
        orphan = "d" * 32
        atomic_write(retire / (orphan + ".json"),
                     canonical({"id": orphan, "queue": "notes", "seq": 3,
                                "id_generated": True, "refs": []}))
        store._reconcile_retirements()
        self.assertFalse((retire / (orphan + ".json")).exists())

        # A caller removal records an intent that expires while keeping its
        # tombstone, and its outgoing refs are finished idempotently.
        caller_id, target_id = "c" * 32, "e" * 32
        atomic_write(pointers / (caller_id + ".json"),
                     canonical({"queue": "notes", "seq": 5}))
        atomic_write(root / "queues" / "refs" / target_id / "to.json",
                     canonical([{"id": caller_id, "queue": "notes", "seq": 5}]))
        atomic_write(retire / (caller_id + ".json"),
                     canonical({"id": caller_id, "queue": "notes", "seq": 5,
                                "id_generated": False, "refs": [target_id]}))
        store._reconcile_retirements()
        self.assertFalse((retire / (caller_id + ".json")).exists())
        self.assertTrue((pointers / (caller_id + ".json")).exists())
        self.assertEqual(store._refs_to(target_id), [])
        store._reconcile_retirements()  # repeated passes leave no phantom or orphan
        self.assertEqual(store._refs_to(target_id), [])
        self.assertEqual(list(retire.glob("*.json")), [])

    def test_legacy_retire_intent_still_retires_its_pointer(self):
        """An intent written before outgoing refs were recorded survives an upgrade."""
        root = self.root / "retire-legacy"
        store = QueueStore(root, self.queues)
        pointers, retire = root / "queues" / "ids", retirement_bucket(root)
        legacy_id = "a" * 32
        pointer = pointers / (legacy_id + ".json")
        intent = retire / (legacy_id + ".json")
        atomic_write(pointer, canonical({"queue": "notes", "seq": 1,
                                         "id_generated": True}))
        atomic_write(intent, canonical({"id": legacy_id, "queue": "notes", "seq": 1,
                                        "id_generated": True}))
        store._reconcile_retirements()
        self.assertFalse(pointer.exists())
        self.assertFalse(intent.exists())
        store._reconcile_retirements()  # no orphan after repeated passes
        self.assertFalse(pointer.exists())
        self.assertFalse(intent.exists())

        # A prune interrupted before unlink can also reuse matching older evidence.
        message = store.append("notes", {}, "host", now=NOW)
        live_id, seq = message["id"], message["seq"]
        atomic_write(retire / f"{live_id}.json", canonical({"id": live_id, "queue": "notes",
                                                           "seq": seq, "id_generated": True}))
        self.assertEqual(store._reconcile_retirements(limit=1), 1)
        self.assertEqual(store._retire_path(live_id).parent.name, queue_module._RETIRE_BUCKETS[0])
        store._remove_message("notes", seq, message)
        self.assertIsNone(store._message("notes", seq))
        self.assertFalse(store._retire_pending(live_id))

    def test_malformed_retire_intent_licenses_no_deletion(self):
        root = self.root / "retire-unsafe"
        store = QueueStore(root, self.queues)
        pointers, retire = root / "queues" / "ids", retirement_bucket(root)
        atomic_write(root / "queues" / "notes" / "head.json", canonical({"seq": 1}))
        live = store.append("notes", {}, "host", now=NOW)
        cases = [
            {"id": "1" * 32, "queue": "notes", "seq": 1},  # no generated marker or refs
            {"id": "2" * 32, "queue": "notes", "id_generated": True,
             "refs": []},  # no seq
            {"id": "3" * 32, "queue": "notes", "seq": 2, "id_generated": True,
             "refs": []},  # wrong seq
            {"id": "4" * 32, "queue": "missing", "seq": 1, "id_generated": True,
             "refs": []},
            {"id": "5" * 32, "queue": "notes", "seq": 1, "id_generated": True,
             "refs": [], "extra": 1},
            {"id": "7" * 32, "queue": "notes", "seq": 1, "id_generated": True,
             "refs": ["not-an-id"]},
            {"id": "8" * 32, "queue": "notes", "seq": 1, "id_generated": True,
             "refs": "ab" * 16},
            {"id": "9" * 32, "queue": "notes", "seq": 1, "id_generated": "yes",
             "refs": []},
        ]
        for index, intent in enumerate(cases):
            message_id = intent["id"]
            with self.subTest(index=index):
                pointer = pointers / (message_id + ".json")
                atomic_write(pointer, canonical({"queue": "notes", "seq": 1,
                                                 "id_generated": True}))
                path = retire / (message_id + ".json")
                atomic_write(path, canonical(intent))
                store._reconcile_retirements()
                self.assertTrue(pointer.exists())
                self.assertEqual(store._retire_path(message_id).read_bytes(), canonical(intent))
        broken = "6" * 32
        atomic_write(pointers / (broken + ".json"),
                     canonical({"queue": "notes", "seq": 1, "id_generated": True}))
        atomic_write(retire / (broken + ".json"), b"not json")
        store._reconcile_retirements()
        self.assertTrue((pointers / (broken + ".json")).exists())
        self.assertEqual(store._retire_path(broken).read_bytes(), b"not json")

        # A well-formed intent over a caller-supplied tombstone is unsafe, and
        # so is one over a pointer whose body is still live.
        caller_id = "a" * 32
        atomic_write(pointers / (caller_id + ".json"), canonical({"queue": "notes", "seq": 1}))
        atomic_write(retire / (caller_id + ".json"),
                     canonical({"id": caller_id, "queue": "notes", "seq": 1,
                                "id_generated": True, "refs": []}))
        live_intent = retire / (live["id"] + ".json")
        atomic_write(live_intent, canonical({"id": live["id"], "queue": "notes",
                                             "seq": live["seq"], "id_generated": True,
                                             "refs": []}))
        store._reconcile_retirements()
        self.assertTrue((pointers / (caller_id + ".json")).exists())
        self.assertTrue((pointers / (live["id"] + ".json")).exists())
        self.assertTrue(store._retire_path(live["id"]).is_file())
        self.assertTrue(store._retire_path(caller_id).is_file())
        # A caller intent naming the wrong body is unsafe even with valid refs.
        wrong = "b" * 32
        atomic_write(pointers / (wrong + ".json"), canonical({"queue": "notes", "seq": 9}))
        atomic_write(retire / (wrong + ".json"),
                     canonical({"id": wrong, "queue": "notes", "seq": 1,
                                "id_generated": False, "refs": []}))
        store._reconcile_retirements()
        self.assertTrue((pointers / (wrong + ".json")).exists())
        self.assertTrue(store._retire_path(wrong).is_file())

    def test_migrate_cursors_converts_once_without_importing_woken(self):
        queue = self.root / "queues" / "tasks"
        for seq in range(1, 5):
            atomic_write(queue / "messages" / f"{seq:020d}.json", canonical({
                "queue": "tasks", "seq": seq, "id": f"{seq:032x}", "author": "operator",
                "at": NOW, "deliver_at": None, "refs": [], "body": BODY}))
        atomic_write(queue / "head.json", canonical({"seq": 4}))
        cursors, woken = queue / "cursors", queue / "woken"
        atomic_write(cursors / "role_alpha.json", canonical({"seq": 2}))
        atomic_write(cursors / "role_beta.json", canonical({"seq": 1}))
        atomic_write(cursors / "operator.json", canonical({"seq": 4}))
        atomic_write(woken / "role_alpha.json", canonical({"seq": 4}))
        atomic_write(woken / "role_beta.json", canonical({"seq": 4}))
        ghost = self.root / "queues" / "ghosts" / "cursors" / "host.json"
        atomic_write(ghost, canonical({"seq": 3}))

        self.assertEqual(self.store.migrate_cursors(), {"migrated": 3})
        self.assertEqual([path.name for path in cursors.glob("*.json")], [])
        self.assertEqual([path.name for path in woken.glob("*.json")], [])
        marker = self.root / "queues" / "delivery-migration.json"
        self.assertEqual(set(json.loads(marker.read_text(encoding="utf-8"))), {"at"})
        self.assertTrue(ghost.exists())  # only declared queues convert
        for seq in (1, 2):
            self.assertEqual(self.store._delivery("tasks", seq, "role:alpha")["unit"], "migration")
            self.assertTrue(self.store.delivered("tasks", seq, "role:alpha"))
        self.assertFalse(self.store.delivered("tasks", 3, "role:alpha"))  # woken 4 not imported
        self.assertTrue(self.store.delivered("tasks", 1, "role:beta"))
        self.assertFalse(self.store.delivered("tasks", 2, "role:beta"))
        for seq in (1, 2, 3, 4):  # operator cursor, not a woken seq
            self.assertEqual(self.store._delivery("tasks", seq, "operator")["unit"], "migration")
        self.assertEqual(self.store.migrate_cursors(), {"migrated": 0})

        # First queue access converts too, once, without importing woken seqs.
        root = self.root / "later"
        store = QueueStore(root, self.queues)
        atomic_write(root / "queues" / "notes" / "messages" / f"{1:020d}.json", canonical({
            "queue": "notes", "seq": 1, "id": "a" * 32, "author": "operator",
            "at": NOW, "deliver_at": None, "refs": [], "body": {}}))
        atomic_write(root / "queues" / "notes" / "head.json", canonical({"seq": 1}))
        cursor = root / "queues" / "notes" / "cursors" / "role_alpha.json"
        woken_file = root / "queues" / "notes" / "woken" / "operator.json"
        atomic_write(cursor, canonical({"seq": 1}))
        atomic_write(woken_file, canonical({"seq": 1}))
        store.read("notes", "role:alpha", now=NOW)
        self.assertTrue(store.delivered("notes", 1, "role:alpha"))
        self.assertFalse(cursor.exists())
        self.assertFalse(woken_file.exists())

    def test_pending_returns_oldest_page_and_drains_in_order(self):
        total = PAGE_DEFAULT + 7
        for number in range(total):
            self.store.append("notes", {"n": number}, "host", now=OLD)
        seen = []
        while True:
            page = self.store.pending("notes", "role:alpha", newest=PAGE_DEFAULT, now=NOW)
            batch = [m["body"]["n"] for m in page["messages"]]
            self.assertEqual(batch, list(range(len(seen), min(len(seen) + PAGE_DEFAULT, total))))
            self.assertEqual(page["count"], total - len(seen))
            seen.extend(batch)
            for message in page["messages"]:
                self.store.record_delivery("notes", message["seq"], "role:alpha", "read", now=NOW)
            if not page["more"]:
                break
        self.assertEqual((page["through"], len(seen)), (total, total))
        self.assertEqual(self.store.pending("notes", "role:alpha",
                                            newest=PAGE_DEFAULT, now=NOW)["count"], 0)

    def test_read_with_unit_records_delivery_and_skips_delivered(self):
        messages = [self.store.append("notes", {"n": number}, "host", now=OLD)
                    for number in range(3)]
        page = self.store.read("notes", "role:alpha", limit=2, unit="consume", now=NOW)
        self.assertEqual([m["id"] for m in page["messages"]],
                         [m["id"] for m in messages[:2]])
        for message in messages[:2]:
            self.assertEqual(self.store._delivery("notes", message["seq"], "role:alpha"),
                             {"unit": "consume", "at": NOW})
            self.assertTrue(self.store.delivered("notes", message["seq"], "role:alpha"))
        self.assertFalse(self.store.delivered("notes", messages[2]["seq"], "role:alpha"))
        facts = self.store.pending("notes", "role:alpha", now=NOW)
        self.assertEqual([m["id"] for m in facts["messages"]], [messages[2]["id"]])
        remaining = self.store.read("notes", "role:alpha", unit="consume", now=NOW)
        self.assertEqual([m["id"] for m in remaining["messages"]], [messages[2]["id"]])
        self.assertEqual(self.store.read("notes", "role:alpha", now=NOW)["messages"], [])
        # An explicit cursor still pages the delivered history, without writing.
        self.assertEqual([m["seq"] for m in self.store.read("notes", "role:alpha",
                                                            cursor=0, now=NOW)["messages"]],
                         [m["seq"] for m in messages])
        self.assertEqual(self.store.read("notes", "role:alpha", now=NOW,
                                         unit="again")["messages"], [])
        self.assertEqual(self.store._delivery("notes", messages[0]["seq"],
                                              "role:alpha")["unit"], "consume")
        for unit in ("x" * 129, "bad\x00", 3):
            with self.subTest(unit=str(unit)[:20]), self.assertRaises(Denied):
                self.store.read("notes", "role:alpha", unit=unit, now=NOW)

    def test_delivery_fact_stops_a_wake_without_a_reader_call(self):
        message = self.store.append("tasks", BODY, "operator", now=NOW)
        self.assertTrue(self.store.due("tasks", "role:alpha", now=NOW))
        self.assertEqual(self.store.pending("tasks", "role:alpha", now=NOW)["count"], 1)
        self.store.record_delivery("tasks", message["seq"], "role:alpha", "read", now=NOW)
        self.assertFalse(self.store.due("tasks", "role:alpha", now=NOW))
        self.assertEqual(self.store.pending("tasks", "role:alpha", now=NOW)["count"], 0)
        # Another reader's facts are independent: it still has the message pending.
        self.assertEqual(self.store.pending("tasks", "role:beta", now=NOW)["count"], 1)

    def test_delivered_prefix_beyond_page_max_cannot_hide_later_messages(self):
        # A delivered prefix longer than the page bound must not push a later
        # undelivered message out of reach of wake, opening, read or deadline.
        # role:beta has no fact, so retention keeps the prefix live. Seed
        # exactly PAGE_MAX + 1 delivered messages with their facts and skip
        # run; the boundary, not the cost of each append, is what is tested.
        seed_messages(self.root, "tasks", 1, PAGE_MAX + 1,
                      author="operator", body=lambda seq: BODY)
        seed_deliveries(self.root, "tasks", "role:alpha", PAGE_MAX + 1)
        future = self.store.append("tasks", BODY, "operator", now=NOW, deliver_at=SOONER)
        self.assertEqual(self.store.next_delivery("tasks", "role:alpha", now=NOW),
                         _instant(SOONER, "deliver_at"))
        self.assertFalse(self.store.due("tasks", "role:alpha", now=NOW))
        self.assertTrue(self.store.due("tasks", "role:alpha", now=SOONER))
        facts = self.store.pending("tasks", "role:alpha", now=SOONER)
        self.assertEqual(facts["count"], 1)
        self.assertEqual([m["seq"] for m in facts["messages"]], [future["seq"]])
        page = self.store.read("tasks", "role:alpha", unit="read", now=SOONER)
        self.assertEqual([m["seq"] for m in page["messages"]], [future["seq"]])
        self.assertTrue(self.store.delivered("tasks", future["seq"], "role:alpha"))
        self.assertFalse(self.store.due("tasks", "role:alpha", now=SOONER))

    def test_explicit_cursor_read_records_delivery_for_returned_rows(self):
        # Handover is authoritative: a cursor sets only the page start, and
        # every row a read returns is recorded delivered (matching the docs).
        message = self.store.append("tasks", BODY, "operator", now=NOW)
        self.assertFalse(self.store.delivered("tasks", message["seq"], "role:alpha"))
        page = self.store.read("tasks", "role:alpha", cursor=0, unit="read", now=NOW)
        self.assertEqual([m["seq"] for m in page["messages"]], [message["seq"]])
        self.assertTrue(self.store.delivered("tasks", message["seq"], "role:alpha"))
        self.assertFalse(self.store.due("tasks", "role:alpha", now=NOW))
        self.assertEqual(self.store.read("tasks", "role:alpha", unit="read",
                                         now=NOW)["messages"], [])

    def test_due_and_next_delivery_skip_delivered_and_respect_head_of_line(self):
        first = self.store.append("tasks", BODY, "operator", now=NOW)
        future = self.store.append("tasks", BODY, "operator", now=NOW, deliver_at=SOONER)
        self.assertEqual(self.store.next_delivery("tasks", "role:alpha", now=NOW),
                         _instant(SOONER, "deliver_at"))
        self.store.record_delivery("tasks", first["seq"], "role:alpha", "read", now=NOW)
        self.assertFalse(self.store.due("tasks", "role:alpha", now=NOW))
        self.assertEqual(self.store.next_delivery("tasks", "role:alpha", now=NOW),
                         _instant(SOONER, "deliver_at"))
        self.assertTrue(self.store.due("tasks", "role:alpha", now=SOONER))
        self.store.record_delivery("tasks", future["seq"], "role:alpha", "read", now=SOONER)
        self.assertFalse(self.store.due("tasks", "role:alpha", now=SOONER))
        self.assertIsNone(self.store.next_delivery("tasks", "role:alpha", now=SOONER))
        # A later, undelivered due message wakes the reader again.
        latest = self.store.append("tasks", BODY, "operator", now=SOONER)
        self.assertTrue(self.store.due("tasks", "role:alpha", now=SOONER))
        self.store.record_delivery("tasks", latest["seq"], "role:alpha", "read", now=SOONER)
        self.assertFalse(self.store.due("tasks", "role:alpha", now=SOONER))

    def test_retention_requires_delivery_fact_for_each_concrete_reader(self):
        message = self.store.append("notes", {}, "host", now=OLD)
        self.store.record_delivery("notes", message["seq"], "role:alpha", "read", now=NOW)
        self.store.read("notes", "role:alpha", now=NOW)  # operator has no fact
        self.assertEqual(self.store.message(message["id"], "role:alpha"), message)
        directory = self.root / "queues" / "notes" / "delivery" / f"{message['seq']:020d}"
        self.store.record_delivery("notes", message["seq"], "operator", "read", now=NOW)
        self.store.read("notes", "role:alpha", now=NOW)
        with self.assertRaises(Denied):
            self.store.message(message["id"], "role:alpha")
        self.assertFalse(directory.exists())  # the removal took the facts with it
        self.assertFalse(self.store.delivered("notes", message["seq"], "operator"))

        # A wildcard reader cannot be proven covered, so retention fails closed.
        raw = copy.deepcopy(DECLARATIONS)
        raw["wild"] = {"write": ["host"], "read": ["role:*", "role:alpha", "operator"],
                       "retain_days": 1}
        store = QueueStore(self.root / "wild", parse_queues(raw))
        kept = store.append("wild", {}, "host", now=OLD)
        self.deliver(store, "wild", kept, now=NOW)
        store.read("wild", "role:alpha", now=NOW)
        self.assertEqual(store.message(kept["id"], "role:alpha"), kept)

class QueueAuthorityTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        raw = copy.deepcopy(DECLARATIONS)

        def declared(replace=None, remove=None):
            spec = {"write": ["role:*", "host", "operator"],
                    "read": ["role:alpha", "role:beta", "operator"],
                    "retain_days": 30}
            if replace is not None:
                spec["replace"] = replace
            if remove is not None:
                spec["remove"] = remove
            return spec

        raw["edits"] = declared()
        raw["open_edits"] = declared(replace=["operator", "role:alpha"])
        raw["closed_edits"] = declared(replace=[])
        raw["erased"] = declared(remove=["operator"])
        raw["owned"] = declared(remove=["author"])
        raw["waking"] = declared(remove=["operator"])
        raw["waking"]["wake"] = ["role:alpha", "role:beta"]
        raw["waking"]["remove_wake"] = True
        raw["quiet"] = declared(remove=["operator"])
        raw["quiet"]["wake"] = ["role:alpha", "role:beta"]
        raw["authored"] = declared(remove=["author"])
        raw["authored"]["wake"] = ["role:alpha"]
        raw["authored"]["remove_wake"] = True
        self.store = QueueStore(self.root, parse_queues(raw))

    def test_missing_stored_author_fails_closed_on_replace_and_remove(self):
        target = self.store.append("edits", BODY, "operator")
        path = self.root / "queues" / "edits" / "messages" / f"{target['seq']:020d}.json"
        raw = json.loads(path.read_text(encoding="utf-8"))
        del raw["author"]
        atomic_write(path, canonical(raw))
        with self.assertRaises(Denied):
            self.store.append("edits", BODY, "operator", replaces=target["id"])
        with self.assertRaises(Denied):
            self.store.remove(target["id"], "operator")
        # The corrupt body stays on disk: neither path licenses deletion.
        self.assertEqual(self.store.message(target["id"], "operator")["id"], target["id"])

    def test_default_replacement_is_by_the_author(self):
        original = self.store.append("edits", BODY, "operator")
        with self.assertRaises(Denied):
            self.store.append("edits", BODY, "role:alpha", replaces=original["id"])
        # The default remove list grants nobody, so no operation is exposed.
        with self.assertRaises(Denied):
            self.store.remove(original["id"], "operator")
        with self.assertRaises(Denied):
            self.store.remove(original["id"], "role:alpha")
        rewritten = self.store.append("edits", BODY, "operator", replaces=original["id"])
        self.assertEqual(rewritten["replaces"], original["id"])
        self.assertEqual(self.store.message(original["id"], "role:alpha")["replaced_by"],
                         rewritten["id"])

    def test_declared_replacement_authorities(self):
        original = self.store.append("open_edits", BODY, "operator")
        by_delegate = self.store.append("open_edits", BODY, "role:alpha",
                                        replaces=original["id"])
        self.assertEqual(by_delegate["replaces"], original["id"])
        self.store.append("open_edits", BODY, "operator", replaces=by_delegate["id"])
        with self.assertRaises(Denied):
            self.store.append("open_edits", BODY, "role:alpha",
                              replaces=by_delegate["id"])
        closed = self.store.append("closed_edits", BODY, "operator")
        for actor in ("operator", "role:alpha"):
            with self.subTest(actor=actor), self.assertRaises(Denied):
                self.store.append("closed_edits", BODY, actor, replaces=closed["id"])

    def test_declared_removal_leaves_a_minimal_tombstone(self):
        target = self.store.append("erased", BODY, "operator", now=NOW)
        reply = self.store.append("notes", {}, "role:alpha", now=NOW, refs=[target["id"]])
        # The removal fact is published before the body is unlinked.
        with patch.object(queue_module, "atomic_write",
                          side_effect=queue_module.atomic_write) as write:
            result = self.store.remove(target["id"], "operator", now=LATER)
        self.assertEqual(result, {"id": target["id"], "seq": target["seq"],
                                  "queue": "erased",
                                  "removed": {"by": "operator", "at": LATER,
                                          "id": target["id"]}})
        self.assertTrue(any(call.args[0].parent.name == "removed"
                            for call in write.call_args_list))
        self.assertFalse((self.root / "queues" / "erased" / "messages"
                          / f"{target['seq']:020d}.json").exists())
        fact = json.loads((self.root / "queues" / "erased" / "removed"
                           / f"{target['seq']:020d}.json").read_text())
        self.assertEqual(fact, {"by": "operator", "at": LATER, "id": target["id"]})
        view = self.store.message(target["id"], "role:alpha", unit="probe", now=NOW)
        self.assertEqual(view, {"id": target["id"], "seq": target["seq"],
                                "queue": "erased",
                                "removed": {"by": "operator", "at": LATER,
                                        "id": target["id"]}})
        self.assertNotIn("body", view)
        self.assertFalse(self.store.delivered("erased", target["seq"], "role:alpha"))
        rows = self.store.refs(reply["id"], "from", "role:alpha", now=NOW)["messages"]
        self.assertEqual(rows, [view])
        for actor in ("role:alpha", "role:beta", "operator"):
            self.assertEqual(self.store.pending("erased", actor, now=LATER)["count"], 0)
            self.assertEqual(self.store.read("erased", actor, now=LATER)["messages"], [])
            self.assertEqual(self.store.read("erased", actor, cursor=0,
                                             now=LATER)["messages"], [view])
        with self.assertRaises(Denied):
            self.store.remove(target["id"], "operator")
        with self.assertRaises(Denied):
            self.store.remove(target["id"], "role:alpha")
        with self.assertRaises(Denied):
            self.store.message(target["id"], "role:gamma")

    def test_removed_target_keeps_incoming_refs_through_retirement(self):
        target = self.store.append("erased", BODY, "operator", now=NOW)
        target_id = target["id"]
        reply = self.store.append("erased", BODY, "operator", now=NOW, refs=[target_id])
        retirement = retirement_bucket(self.root) / f"{target_id}.json"
        index = self.root / "queues" / "refs" / target_id / "to.json"

        # Leave the retirement intent for the next bounded pass to replay.
        with patch.object(self.store, "_retire_pointer"):
            self.store.remove(target_id, "operator", now=LATER)
        self.assertTrue(retirement.exists())
        self.store.append("erased", BODY, "operator", now=LATER)
        self.assertFalse(retirement.exists())
        self.assertEqual(self.store.refs(target_id, "to", "role:alpha", now=LATER)["messages"],
                         [reply])

        self.store.remove(reply["id"], "operator", now=LATER)
        self.assertFalse(index.exists())

    def test_declared_removal_wakes_only_delivered_wake_readers(self):
        target = self.store.append("waking", BODY, "operator", now=NOW)
        self.store.record_delivery("waking", target["seq"], "role:alpha", "test", now=NOW)
        self.assertFalse(self.store.delivered("waking", target["seq"], "role:beta"))
        # The append wakes both declared readers; clear those to observe only
        # the wake caused by removal.
        for role in ("alpha", "beta"):
            (self.root / "wake" / role).unlink(missing_ok=True)
        removed = self.store.remove(target["id"], "operator", now=LATER)
        wake = self.root / "wake" / "alpha"
        self.assertTrue(wake.exists())
        self.assertEqual(set(json.loads(wake.read_text(encoding="utf-8"))), {"at"})
        self.assertFalse((self.root / "wake" / "beta").exists())
        self.assertFalse((self.root / "wake" / "operator").exists())
        for reader in ("role:alpha", "role:beta"):
            with self.subTest(reader=reader):
                view = self.store.message(target["id"], reader, unit="probe", now=NOW)
                self.assertEqual(view["removed"], removed["removed"])
                self.assertNotIn("body", view)
                rows = self.store.read("waking", reader, cursor=0, now=LATER)["messages"]
                self.assertEqual(rows, [view])
        self.assertFalse(self.store.delivered("waking", target["seq"], "role:alpha"))

    def test_removal_without_declared_wake_touches_no_wake(self):
        target = self.store.append("quiet", BODY, "operator", now=NOW)
        self.store.record_delivery("quiet", target["seq"], "role:alpha", "test", now=NOW)
        for role in ("alpha", "beta"):
            (self.root / "wake" / role).unlink(missing_ok=True)
        self.store.remove(target["id"], "operator", now=LATER)
        self.assertFalse(any((self.root / "wake").iterdir()))

    def test_removal_does_not_wake_the_author_without_delivery(self):
        message = self.store.append("authored", BODY, "role:alpha", now=NOW)
        # An append credits its author when it may read the queue; clear that
        # fact so authorship alone has to stand in for delivery.
        self.store._remove_delivery("authored", message["seq"])
        self.assertFalse(self.store.delivered("authored", message["seq"], "role:alpha"))
        self.store.remove(message["id"], "role:alpha", now=LATER)
        self.assertFalse((self.root / "wake" / "alpha").exists())

    def test_removal_fact_precedes_the_body_unlink(self):
        message = self.store.append("erased", BODY, "operator")
        body = (self.root / "queues" / "erased" / "messages"
                / f"{message['seq']:020d}.json")
        original = queue_module.atomic_write

        def refuse_fact(path, *args, **kwargs):
            if path.parent.name == "removed":
                raise Denied("removal fact unavailable")
            return original(path, *args, **kwargs)

        with patch.object(queue_module, "atomic_write", side_effect=refuse_fact):
            with self.assertRaisesRegex(Denied, "removal fact unavailable"):
                self.store.remove(message["id"], "operator")
        self.assertTrue(body.exists())
        self.assertTrue((self.root / "queues" / "intent.json").exists())
        self.assertIn("removed", self.store.message(message["id"], "role:alpha"))
        self.assertFalse(body.exists())

    def test_interrupted_remove_intent_recovers_before_by_id_read(self):
        message = self.store.append("erased", BODY, "operator", now=NOW)
        intent = self.root / "queues" / "intent.json"
        fact = (self.root / "queues" / "erased" / "removed"
                / f"{message['seq']:020d}.json")
        body = (self.root / "queues" / "erased" / "messages"
                / f"{message['seq']:020d}.json")
        original = queue_module.atomic_write

        def stop_after_intent(path, *args, **kwargs):
            result = original(path, *args, **kwargs)
            if Path(path) == intent:
                raise RuntimeError("interrupted after removal intent")
            return result

        with patch.object(queue_module, "atomic_write", side_effect=stop_after_intent):
            with self.assertRaisesRegex(RuntimeError, "after removal intent"):
                self.store.remove(message["id"], "operator", now=LATER)
        self.assertTrue(intent.exists())
        self.assertFalse(fact.exists())
        self.assertTrue(body.exists())

        # The next read completes the committed operation before exposing data.
        view = self.store.message(message["id"], "role:alpha", unit="probe", now=NOW)
        self.assertEqual(view["removed"]["id"], message["id"])
        self.assertNotIn("body", view)
        self.assertFalse(body.exists())
        self.assertFalse(intent.exists())
        self.assertNotIn("id_generated", self.store._id_pointer(message["id"]))

    def test_interrupted_remove_after_fact_recovers_body_cleanup_and_wake(self):
        message = self.store.append("waking", BODY, "operator", now=NOW)
        reply = self.store.append("notes", {}, "role:alpha", refs=[message["id"]], now=NOW)
        self.store.record_delivery("waking", message["seq"], "role:alpha", "test", now=NOW)
        for role in ("alpha", "beta"):
            (self.root / "wake" / role).unlink(missing_ok=True)
        intent = self.root / "queues" / "intent.json"
        fact = (self.root / "queues" / "waking" / "removed"
                / f"{message['seq']:020d}.json")
        body = (self.root / "queues" / "waking" / "messages"
                / f"{message['seq']:020d}.json")

        with patch.object(self.store, "_remove_message",
                          side_effect=RuntimeError("interrupted after removal fact")):
            with self.assertRaisesRegex(RuntimeError, "after removal fact"):
                self.store.remove(message["id"], "operator", now=LATER)
        self.assertTrue(intent.exists())
        self.assertTrue(fact.exists())
        self.assertTrue(body.exists())
        self.assertFalse((self.root / "wake" / "alpha").exists())

        history = self.store.read("waking", "role:alpha", cursor=0, now=LATER)["messages"]
        self.assertEqual(len(history), 1)
        self.assertEqual(history[0]["id"], message["id"])
        self.assertIn("removed", history[0])
        self.assertNotIn("body", history[0])
        ref_rows = self.store.refs(reply["id"], "from", "role:alpha", now=NOW)["messages"]
        self.assertEqual(len(ref_rows), 1)
        self.assertEqual(ref_rows[0]["id"], message["id"])
        self.assertIn("removed", ref_rows[0])
        self.assertNotIn("body", ref_rows[0])
        view = self.store.message(message["id"], "role:alpha", unit="probe", now=NOW)
        self.assertEqual(view["removed"]["id"], message["id"])
        self.assertNotIn("body", view)
        self.assertFalse(body.exists())
        self.assertFalse(intent.exists())
        self.assertTrue((self.root / "wake" / "alpha").exists())
        self.assertFalse((self.root / "wake" / "beta").exists())
        self.assertFalse(self.store.delivered("waking", message["seq"], "role:alpha"))

    def test_interrupted_remove_after_body_unlink_recovers_retirement(self):
        target = self.store.append("checks", {}, "host", now=NOW)
        message = self.store.append("erased", BODY, "operator", now=NOW, refs=[target["id"]])
        survivor = self.store.append("erased", BODY, "operator", now=NOW, refs=[target["id"]])
        index = self.root / "queues" / "refs" / target["id"] / "to.json"
        intent = self.root / "queues" / "intent.json"
        retirement = retirement_bucket(self.root) / f"{message['id']}.json"
        body = (self.root / "queues" / "erased" / "messages"
                / f"{message['seq']:020d}.json")

        def stop_after_unlink(queue, seq):
            self.assertEqual((queue, seq), ("erased", message["seq"]))
            self.assertFalse(body.exists())
            raise RuntimeError("interrupted after body unlink")

        with patch.object(self.store, "_remove_delivery", side_effect=stop_after_unlink):
            with self.assertRaisesRegex(RuntimeError, "after body unlink"):
                self.store.remove(message["id"], "operator", now=LATER)
        self.assertTrue(intent.exists())
        self.assertTrue(retirement.exists())
        self.assertIs(json.loads(retirement.read_bytes())["pruned"], False)
        self.assertFalse(self.store._pruned("erased", message["seq"]))
        self.assertFalse(body.exists())

        view = self.store.message(message["id"], "role:alpha", now=NOW)
        self.assertEqual(view["removed"]["id"], message["id"])
        self.assertNotIn("body", view)
        self.assertFalse(intent.exists())
        self.assertFalse(retirement.exists())
        self.assertNotIn("id_generated", self.store._id_pointer(message["id"]))
        self.assertEqual(json.loads(index.read_bytes()),
                         [{key: survivor[key] for key in ("id", "queue", "seq", "author")}])

    def test_removal_authority_is_the_original_author(self):
        mine = self.store.append("owned", BODY, "operator", now=NOW)
        theirs = self.store.append("owned", BODY, "role:alpha", now=NOW)
        with self.assertRaises(Denied):
            self.store.remove(theirs["id"], "operator")
        with self.assertRaises(Denied):
            self.store.remove(mine["id"], "role:alpha")
        self.assertEqual(self.store.remove(mine["id"], "operator", now=LATER)["removed"],
                         {"by": "operator", "at": LATER, "id": mine["id"]})
        self.assertEqual(self.store.message(mine["id"], "role:alpha", now=LATER)["removed"]["by"],
                         "operator")
        self.assertEqual(self.store.remove(theirs["id"], "role:alpha", now=LATER)["removed"],
                         {"by": "role:alpha", "at": LATER, "id": theirs["id"]})

    def test_removed_rows_are_listed_in_both_ref_directions(self):
        target = self.store.append("erased", BODY, "operator", id="ab" * 16)
        reply = self.store.append("notes", {}, "role:alpha", refs=[target["id"]])
        removed = self.store.remove(target["id"], "operator", now=LATER)
        view = {"id": target["id"], "seq": target["seq"], "queue": "erased",
                "removed": removed["removed"]}
        self.assertEqual(self.store.refs(reply["id"], "from", "role:alpha")["messages"],
                         [view])
        # A pointer left in a 'to' index to a removed body still names it,
        # without exposing a body or crediting delivery.
        atomic_write(self.root / "queues" / "refs" / reply["id"] / "to.json",
                     canonical([{"id": target["id"], "queue": "erased", "seq": target["seq"]}]))
        rows = self.store.refs(reply["id"], "to", "role:alpha", unit="probe")["messages"]
        self.assertEqual(rows, [view])
        self.assertFalse(self.store.delivered("erased", target["seq"], "role:alpha"))

    def test_history_read_reports_removed_rows_without_body_or_delivery(self):
        target = self.store.append("erased", BODY, "operator", id="ab" * 16, now=OLD)
        self.store.remove(target["id"], "operator", now=LATER)
        with patch.object(self.store, "_due", side_effect=AssertionError("due checked")):
            page = self.store.read("erased", "role:alpha", cursor=0, unit="probe", now=NOW)
        self.assertEqual(page["messages"], [
            {"id": target["id"], "seq": target["seq"], "queue": "erased",
             "removed": {"by": "operator", "at": LATER, "id": target["id"]}}])
        self.assertFalse(page["delayed"])
        self.assertFalse(self.store.delivered("erased", target["seq"], "role:alpha"))
        # The ordinary undelivered path crosses the gap without a removed row.
        self.assertEqual(self.store.read("erased", "role:alpha", now=NOW)["messages"], [])

    def test_legacy_removal_fact_still_names_its_message_in_history(self):
        target = self.store.append("erased", BODY, "operator", id="ef" * 16, now=OLD)
        legacy = {"by": "operator", "at": LATER}
        path = self.root / "queues" / "erased" / "removed" / f"{target['seq']:020d}.json"
        self.store.remove(target["id"], "operator", now=LATER)
        atomic_write(path, canonical(legacy))
        # History without an inline id never returns a partial row.
        with self.assertRaisesRegex(Denied, "missing its id"):
            self.store.read("erased", "role:alpha", cursor=0, now=NOW)
        # A by-id read reconstructs the inline id on demand and returns a
        # complete row.
        view = self.store.message(target["id"], "role:alpha", now=NOW)
        self.assertEqual(view, {"id": target["id"], "seq": target["seq"],
                               "queue": "erased",
                               "removed": {**legacy, "id": target["id"]}})
        page = self.store.read("erased", "role:alpha", cursor=0, now=NOW)
        self.assertEqual(page["messages"], [view])

    def test_corrupt_removal_fact_id_does_not_hide_later_rows(self):
        first = self.store.append("erased", BODY, "operator", now=OLD)
        second = self.store.append("erased", BODY, "operator", now=OLD)
        self.store.remove(first["id"], "operator", now=LATER)
        path = (self.root / "queues" / "erased" / "removed"
                / f"{first['seq']:020d}.json")
        raw = json.loads(path.read_text(encoding="utf-8"))
        raw["id"] = "not-an-id"
        atomic_write(path, canonical(raw))
        page = self.store.read("erased", "role:alpha", cursor=0, now=NOW)
        self.assertEqual([row["seq"] for row in page["messages"]], [second["seq"]])
        self.assertEqual(page["messages"][0]["id"], second["id"])

    def test_corrupt_removal_fact_fails_closed(self):
        message_id = "ab" * 16
        message = self.store.append("erased", BODY, "operator", id=message_id)
        reply = self.store.append("notes", {}, "role:alpha", refs=[message["id"]])
        # Simulate an interrupted removal: the body is gone, the id is still
        # resolvable and the outgoing ref has not been reconciled yet.
        (self.root / "queues" / "erased" / "messages"
         / f"{message['seq']:020d}.json").unlink()
        path = (self.root / "queues" / "erased" / "removed" / f"{message['seq']:020d}.json")
        for payload in (b"not json", canonical({"by": "operator"}),
                        canonical({"by": "writer", "at": NOW}),
                        canonical({"by": "role:*", "at": NOW}),
                        canonical({"by": "operator", "at": "2020-01-01T00:00:00"}),
                        canonical({"by": "operator", "at": NOW, "extra": 1})):
            with self.subTest(payload=payload[:50]):
                atomic_write(path, payload)
                with self.assertRaises(Denied):
                    self.store.message(message_id, "role:alpha")
                rows = self.store.refs(reply["id"], "from", "role:alpha")["messages"]
                self.assertEqual(rows, [])  # a corrupt fact is absent, not a body
        atomic_write(path, canonical({"by": "operator", "at": NOW}))
        self.assertEqual(self.store.message(message_id, "role:alpha")["removed"],
                         {"by": "operator", "at": NOW, "id": message_id})
        self.assertEqual(self.store.refs(reply["id"], "from", "role:alpha")["messages"][0],
                         {"id": message_id, "seq": message["seq"], "queue": "erased",
                          "removed": {"by": "operator", "at": NOW, "id": message_id}})


class QueueConfiguration(Fixture):
    def test_top_level_section_and_lazy_project_accessor(self):
        original = self.file.read_text()
        section = '\n[queues.tasks]\nwrite = ["role:*"]\nread = ["role:worker"]\n'
        self.file.write_text(original + section)
        config = load(self.file)
        self.assertEqual(config.queues["tasks"].read, ("role:worker",))
        project = Project(config, self.project.name)
        store = project.kernel_queues
        self.assertIsInstance(store, QueueStore)
        self.assertIs(project.kernel_queues, store)
        self.file.write_text(original + section + 'wake = ["role:reporter"]\n')
        with self.assertRaises(ConfigError):
            load(self.file)


if __name__ == "__main__":
    unittest.main()
