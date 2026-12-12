"""Stage-3 proof: declared work messages rebuild a current item view.

Fixture tests exercise operator conversion and replay through the public CLI,
and non-consuming role query replay through a worker Context. Unit tests cover
replay refusals and page boundaries.
"""
import contextlib
import datetime as dt
import hashlib
import importlib.util
import io
import json
import os
import subprocess
import sys
import tempfile
import tomllib
import unittest
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import call, patch

import support  # noqa: F401  (puts src on the path)
from support import DevelopmentWorkFixture, bind_delivery, capture_main, retired_store
from test_kernel_queues import seed_messages
from mizu.cli import main as cli_main
from mizu.config import load
from mizu.errors import Denied
from mizu.fs import canonical
from mizu.kernel import parse_queues
from mizu.kernel.queue_query import query_queue
from mizu.kernel.queues import QueueStore
from mizu.message_acks import Source as MessageAckSource
from mizu.project import Project
from mizu.work_items import MAX_EVENT_BYTES, MAX_REVISIONS

ROOT = Path(__file__).resolve().parents[1]
VIEW_SCRIPT = ROOT / "examples" / "development" / "work_view.py"
CONVERT_SCRIPT = ROOT / "examples" / "development" / "convert_work.py"
QUEUES = tomllib.loads(
    (ROOT / "examples" / "development" / "queues.toml").read_text(encoding="utf-8")
)["queues"]
SCHEMA = QUEUES["work"]["schema"]
ITEM_A = "wi_" + "a" * 32
ITEM_B = "wi_" + "b" * 32
ITEM_C = "wi_" + "c" * 32
EVENT_EPOCH = dt.datetime(2035, 1, 1, tzinfo=dt.timezone.utc)


def event_time(seq):
    return (EVENT_EPOCH + dt.timedelta(seconds=seq)).isoformat(timespec="seconds")


def load_view():
    directory = str(VIEW_SCRIPT.parent)
    added = directory not in sys.path
    if added:
        sys.path.insert(0, directory)
    try:
        spec = importlib.util.spec_from_file_location("work_view", VIEW_SCRIPT)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module
    finally:
        if added:
            sys.path.remove(directory)


VIEW = load_view()
with patch("sys.path", [str(VIEW_SCRIPT.parent), *sys.path]):
    from work_completion_evidence import (  # noqa: E402 (loaded with work_view)
        HOLDER_ATTESTATION, MAX_EVIDENCE_BYTES, MAX_EVIDENCE_DEPTH, VERIFIED_SNAPSHOT,
    )
    import work_catalog as WORK_CATALOG  # noqa: E402 (loaded with work_view)
import convert_work as CONVERTER  # noqa: E402 (loaded with work_view)
from work_wait_results import (ACK_QUEUE, MAX_DETAIL, QUEUE as RESULTS,
                               build_result)  # noqa: E402 (loaded with work_view)


def row(kind, item, rev, seq, *, refs=None, author=None, **fields):
    body = {"kind": kind, "item": item, "rev": rev, "title": "Title", "status": "open",
            **fields}
    links = ([] if kind == "item" else [f"{seq - 1:032x}"] if seq > 1 else [])
    result = {"seq": seq, "id": f"{seq:032x}", "body": body,
              "refs": links if refs is None else refs, "queue": "work"}
    if author is not None:
        result["author"] = author
    return result


def item_query(item, *, limit=64, select=("seq", "id", "author", "removed", "message")):
    return {"queue": "work", "query": {"scope": {"field": "body.item", "value": item},
                                        "select": list(select), "limit": limit}}


def query_pages(ctx, args):
    pages, cursor = [], None
    for _ in range(8):
        page = ctx.handle("queue_query", {**args, "cursor": cursor} if cursor else args)
        pages.append((cursor, page))
        cursor = page["next"]
        if cursor is None:
            return pages
    raise AssertionError("Target thread did not exhaust within the test's page budget")


def query_pages_after_retention(ctx, args, *, restarts=None):
    """Restart a coherent query if bounded retention retires its cursor key."""
    for attempt in range(4):
        try:
            return query_pages(ctx, args)
        except Denied as exc:
            if str(exc) != "Queue query continuation is invalid or stale" or attempt == 3:
                raise
            if restarts is not None:
                restarts.append(attempt + 1)
    raise AssertionError("unreachable")


def proof_fields(bundle):
    """Fabricate a proof digest together with its matching canonical bundle."""
    encoded = canonical(bundle).decode("utf-8")
    return {"proof": hashlib.sha256(encoded.encode("utf-8")).hexdigest(),
            "proof_bundle": encoded}


def resolution_thread(wait, evidence, *, item=ITEM_A, seq=1):
    bundle = {"wait_rev": 2, "wait_digest": hashlib.sha256(canonical(wait)).hexdigest(),
              "evidence": evidence}
    events = [row("item", item, 1, seq, author="role:worker"),
              row("transition", item, 2, seq + 1, author="role:worker",
                  status="blocked", holder="role:worker"),
              row("wait", item, 2, seq + 2, author="role:worker", status="blocked",
                  body=json.dumps(wait)),
              row("transition", item, 3, seq + 3, author="role:worker", holder="role:worker",
                  reason=VIEW.WAIT_RESOLUTION_REASON, **proof_fields(bundle))]
    for event in events:
        event["at"] = event_time(event["seq"])
    if wait["kind"] == "outside_fact":
        events[-1]["refs"].append(evidence["message_id"])
    return events


def result_resolution_thread(wait_kind, result_kind, detail=None):
    wait = {"kind": wait_kind}
    events = resolution_thread(wait, {})
    tail = events[-2]
    detail = {"fixture": True} if detail is None else detail
    stamp = event_time(4)
    result = {"queue": RESULTS, "author": "host", "seq": 1, "at": event_time(3), "deliver_at": None,
              **build_result(result_kind, tail, holder="role:worker", observed_at=stamp, detail=detail)}
    bundle = json.loads(events[-1]["body"]["proof_bundle"])
    bundle["evidence"] = {"result_id": result["id"], "observed_at": stamp, "detail": detail}
    events[-1]["body"].update(proof_fields(bundle))
    events[-1]["refs"].append(result["id"])
    return events, result


def result_tombstone(result):
    return {"queue": RESULTS, "seq": result["seq"], "id": result["id"], "removed": {
        "by": "operator", "at": event_time(5), "id": result["id"], "binding": {
            "author": result["author"],
            "body_digest": hashlib.sha256(canonical(result["body"])).hexdigest(),
            "refs_digest": hashlib.sha256(canonical(result["refs"])).hexdigest(),
            "deliver_at": result["deliver_at"],
        }}}


def replay_converted(messages, *, snapshot_lookup=None):
    """Replay converter output rows without a queue store."""
    events = []
    for seq, message in enumerate(messages, start=1):
        record = {"seq": seq, "id": message["id"], "author": "host",
                  "refs": message.get("refs", []), "body": message["body"]}
        events.append((record, message["body"]))
    return VIEW.replay_item(events, SCHEMA, set(), snapshot_lookup=snapshot_lookup)


def inline_terminal_messages(messages):
    """Return the archive prefix with a terminal proof inside its transition."""
    terminal_at = next(index for index, message in enumerate(messages)
                       if message["body"]["kind"] == "transition"
                       and message["body"]["status"] in ("done", "dropped"))
    completion_at = next(index for index, message in enumerate(messages)
                         if message["body"]["kind"] == "completion")
    if completion_at != terminal_at + 1:
        raise AssertionError("terminal transition and completion are not adjacent")
    rows = messages[:completion_at + 1]
    transition = dict(rows[terminal_at])
    body = dict(transition["body"])
    completion = rows[completion_at]["body"]
    for name in ("snapshot", "checks", "proof", "proof_bundle"):
        if name in completion:
            body[name] = completion[name]
    transition["body"] = body
    return [*rows[:terminal_at], transition]


class WorkView(DevelopmentWorkFixture):
    def setUp(self):
        super().setUp()
        self.store = self.project.work_items


    def env(self):
        variables = dict(os.environ)
        variables["MIZU_CONFIG"] = str(self.file)
        variables["PYTHONPATH"] = str(ROOT / "src") + os.pathsep + variables.get("PYTHONPATH", "")
        return variables

    def cli_json(self, *args):
        # Queue pages carry non-ASCII attestation text; pin both pipes to
        # UTF-8 so neither an ambient locale nor PYTHONIOENCODING can break
        # this fixture read. The child writes raw UTF-8 (ensure_ascii=False);
        # decoding those bytes as a locale encoding (for example cp1252 on
        # Windows) stays canonical JSON yet breaks the proof digest.
        result = subprocess.run(
            [sys.executable, "-m", "mizu", "--config", str(self.file), *args],
            capture_output=True, text=True, encoding="utf-8",
            env={**self.env(), "PYTHONIOENCODING": "utf-8"}, check=True)
        return json.loads(result.stdout)

    def messages(self):
        page = self.cli_json("queue", "sample", "read", "work", "--host",
                             "--cursor", "0", "--limit", "512")
        return page["messages"]

    def configure_holder_attestation(self):
        text = self.file.read_text()
        marker = "[completion_evidence.by_role]\n"
        self.assertIn(marker, text)
        self.file.write_text(text.replace(
            marker, marker + 'worker = "holder_attestation_v1"\n', 1))
        self.config = load(self.file)
        self.project = Project(self.config, self.project.name)
        self.store = self.project.work_items

    def run_script(self, script, *args):
        # Scripts print ASCII-only JSON; decode as UTF-8 explicitly so a
        # non-UTF-8 locale cannot reinterpret the pipes.
        return subprocess.run([sys.executable, str(script), *args], capture_output=True,
                              text=True, encoding="utf-8", env=self.env(), check=False)

    def convert_chain(self, item):
        return self.run_script(CONVERT_SCRIPT, "--project-root", str(self.project.root),
                               "--item", item)

    def convert_chain_in_process(self, item):
        """Use the same CLI entry points without restarting Python per event."""
        with (patch.dict(os.environ, MIZU_CONFIG=str(self.file)),
              patch.object(CONVERTER, "cli", self.converter_cli_in_process)):
            return capture_main(CONVERTER.main, ["--project-root", str(self.project.root),
                                                 "--item", item])

    def converter_cli_in_process(self, argv, *, stdin=None):
        result = capture_main(cli_main, ["--config", str(self.file), *argv], stdin=stdin)
        if result.returncode != 0:
            detail = result.stderr.strip() or result.stdout.strip() or "no diagnostic"
            raise CONVERTER.ConversionError("CLI failed: " + CONVERTER.bounded(detail))
        return result.stdout

    def view(self, *args):
        return self.run_script(VIEW_SCRIPT, "sample", *args)

    def configure_open_request_queues(self):
        policy = (ROOT / "examples" / "development" / "queues.toml").read_text(
            encoding="utf-8")
        start = policy.index("[queues.work_open_requests]")
        end = policy.index("[queues.work_wait_results]", start)
        config = self.file.read_text(encoding="utf-8")
        self.file.write_text(config.rstrip() + "\n\n" + policy[start:end], encoding="utf-8")
        self.config = load(self.file)
        self.project = Project(self.config, self.project.name)
        self.store = self.project.work_items
        return self.project.kernel_queues

    def wait_results_queue(self):
        config = self.file.read_text(encoding="utf-8")
        self.assertIn("[queues.work_wait_results]", config)
        return self.project.kernel_queues

    def make_item(self, key, title, description, *, scope=None, origin=None):
        options = {"scope": scope, "origin": origin}
        record = self.store.create(idempotency_key=key, title=title, actor="worker",
                                   description=description,
                                   **{name: value for name, value in options.items()
                                      if value is not None})
        return record["record"]["work_item"]["id"]

    def make_snapshot(self, run):
        captured = self.project.snapshots.capture_files(self.project.workspace)
        verification = {"passed": True, "code_digest": captured["code_digest"], "run": run}
        snapshot = self.project.snapshots.create(
            captured, goal="Goal", state="State", run=run, outcome="done",
            summary="Snapshot", verification=verification)
        self.project.snapshots.publish(snapshot)
        return snapshot

    def seed_fingerprint(self):
        root = self.project.root / "work-items"
        return {path.relative_to(root).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
                for path in sorted(root.rglob("*")) if path.is_file()}

    def assert_store_fields(self, view_row, record):
        self.assertEqual(view_row["rev"], record["rev"])
        self.assertEqual(view_row["status"], record["status"])
        self.assertEqual(view_row["title"], record["title"])
        self.assertEqual(view_row.get("body"), record.get("description"))
        self.assertEqual(view_row.get("scope"), record.get("scope"))
        if record.get("origin") is None:
            self.assertNotIn("origin", view_row)
        else:
            self.assertEqual(json.loads(view_row["origin"]), record["origin"])
        holder = record.get("holder")
        self.assertEqual(view_row.get("holder"), "role:" + holder if holder else None)
        self.assertEqual(view_row.get("snapshot"), record.get("snapshot_id"))
        self.assertEqual(view_row.get("reason"), record.get("reason"))
        self.assertEqual(view_row.get("wait"), record.get("wait"))

    def test_converted_chain_reconstructs_current_items_from_the_queue(self):
        opened = self.make_item("view-open", "Open view", "Open description",
                                scope="Open scope", origin="open-origin")
        dropped = self.make_item("view-dropped", "Dropped view", "Dropped description")
        self.store.transition(dropped, expected_rev=1, status="dropped", actor="worker",
                              reason="No longer needed")
        live_wait = {"kind": "deadline", "at": "2035-01-01T00:00:00+00:00"}
        blocked = self.make_item("view-blocked", "Blocked view", "Blocked description")
        self.store.transition(blocked, expected_rev=1, status="blocked", actor="worker",
                              wait=live_wait, reason="Waiting for a wake")
        done = self.make_item("view-done", "Done view", "Done description",
                              scope="Done scope", origin="done-origin")
        wait = {"kind": "deadline", "at": "2035-01-01T00:00:00+00:00"}
        self.store.transition(done, expected_rev=1, status="doing", actor="worker",
                              reason="Claimed")
        self.store.transition(done, expected_rev=2, status="blocked", actor="worker",
                              wait=wait, reason="Waiting")
        self.store.transition(done, expected_rev=3, status="doing", actor="worker",
                              reason="Resumed")
        snapshot = self.make_snapshot("view-run")
        bind_delivery(self.project, done, snapshot["id"], expected_rev=4)
        self.store.transition(done, expected_rev=5, status="done", actor="worker",
                              reason="Finished", snapshot_id=snapshot["id"])
        checked = self.make_item("view-checked", "Checked view", "Checked description")
        self.store.transition(checked, expected_rev=1, status="doing", actor="worker")
        checked_path = self.project.root / "work-items" / checked / "2.json"
        checked_record = json.loads(checked_path.read_text())
        checked_record["checks"] = ["check-a", "check-b"]
        checked_path.write_bytes(canonical(checked_record))
        items = (opened, dropped, blocked, done, checked)
        store_records = {item: self.store.current(item)
                         for item in (opened, dropped, blocked, done)}
        before_files = self.seed_fingerprint()
        before_records = self.store.current_items()

        # This is a multi-item replay proof, not a process-startup test. The
        # conversion suite covers the real script/pipe boundary; run the
        # converter and queue CLI entry points in-process here to avoid one
        # Python child per event while keeping the same validation path.
        for item in items:
            result = self.convert_chain_in_process(item)
            self.assertEqual(result.returncode, 0, result.stderr)
        result = self.view()
        self.assertEqual(result.returncode, 0, result.stderr)
        output = json.loads(result.stdout)
        self.assertEqual(set(output), {
            "project", "items", "coverage", "source_coverage_proved",
            "replay_page_budget",
        })
        self.assertEqual(output["coverage"], "replayed_work_items_only")
        self.assertIs(output["source_coverage_proved"], False)
        self.assertEqual(output["replay_page_budget"], VIEW.MAX_PAGES)
        self.assertEqual(output["project"], "sample")
        by_item = {entry["item"]: entry for entry in output["items"]}
        self.assertEqual(list(by_item), sorted(items))
        self.assertEqual(len(by_item), len(items))

        for item in items:
            if item != checked:
                self.assert_store_fields(by_item[item], store_records[item])
        self.assertEqual(by_item[opened]["kind"], "item")
        self.assertEqual(by_item[opened]["status"], "open")
        self.assertEqual(by_item[dropped]["kind"], "completion")
        self.assertEqual(by_item[dropped]["status"], "dropped")
        self.assertEqual(by_item[done]["kind"], "completion")
        self.assertEqual(by_item[blocked]["wait"], live_wait)
        self.assertEqual(by_item[done]["snapshot"], snapshot["id"])
        self.assertNotIn("wait", by_item[done])  # the blocked wait was resolved
        self.assertEqual(by_item[checked]["checks"], checked_record["checks"])
        self.assertEqual(by_item[checked]["holder"], "role:worker")
        self.assertEqual(self.seed_fingerprint(), before_files)
        self.assertEqual(self.store.current_items(), before_records)

    def test_item_and_default_views_survive_store_retirement(self):
        item = self.make_item("view-retire", "View retire", "View retire")
        self.store.transition(item, expected_rev=1, status="blocked", actor="worker",
                              wait={"kind": "deadline",
                                    "at": "2099-01-01T00:00:00+00:00"},
                              reason="Wait for deadline")
        self.convert_chain_in_process(item)
        modes = (("--item", item), ())
        before = [self.view(*args) for args in modes]
        self.assertEqual([result.returncode for result in before], [0, 0],
                         "".join(result.stderr for result in before))

        with retired_store(self.project):
            after = [self.view(*args) for args in modes]

        for previous, current in zip(before, after):
            self.assertEqual(current.returncode, 0, current.stderr)
            self.assertEqual(current.stderr, "")
            self.assertEqual((current.stdout, current.stderr),
                             (previous.stdout, previous.stderr))

    def test_attested_completion_survives_store_retirement_in_replay(self):
        self.configure_holder_attestation()
        evidence = {"statement": "Reviewed the attached record",
                    "attachment": {"name": "notes.json", "bytes": 42,
                                   "nested": [1, True, None], "note": "日本語 preserved"}}
        item = self.make_item("view-attestation", "Attested view", "Attested description")
        self.store.transition(item, expected_rev=1, status="doing", actor="worker")
        done = self.store.transition(item, expected_rev=2, status="done", actor="worker",
                                     evidence=evidence)
        self.assertEqual(done["completion_policy"], HOLDER_ATTESTATION)
        self.assertEqual(done["completion_evidence"], evidence)
        self.assertIsNone(done["snapshot_id"])
        with patch.dict(os.environ, {"PYTHONIOENCODING": "ascii"}):
            result = self.convert_chain(item)
        self.assertEqual(result.returncode, 0, result.stderr)
        rows = self.messages()

        with retired_store(self.project):
            views = VIEW.project(rows, SCHEMA)

        self.assertEqual(len(views), 1)
        view = views[0]
        self.assertEqual((view["kind"], view["status"], view["rev"]),
                         ("completion", "done", 3))
        self.assertNotIn("snapshot", view)
        self.assertIn("proof_bundle", view)
        self.assertEqual(hashlib.sha256(view["proof_bundle"].encode("utf-8")).hexdigest(),
                         view["proof"])
        bundle = json.loads(view["proof_bundle"])
        self.assertEqual(view["proof_bundle"], canonical(bundle).decode("utf-8"))
        self.assertEqual(bundle["completion_policy"], HOLDER_ATTESTATION)
        self.assertEqual(bundle["completion_evidence"], evidence)
        self.assertEqual(bundle["completion_evidence"]["statement"], evidence["statement"])
        self.assertEqual(bundle["completion_evidence"]["attachment"], evidence["attachment"])
        self.assertNotIn("verification", bundle)

    def test_inline_terminal_attestation_replays_like_archive_completion(self):
        self.configure_holder_attestation()
        evidence = {"statement": "Checked the inline terminal proof"}
        item = self.make_item("inline-attestation", "Inline attestation",
                              "Inline attestation description")
        self.store.transition(item, expected_rev=1, status="doing", actor="worker")
        done = self.store.transition(item, expected_rev=2, status="done", actor="worker",
                                     evidence=evidence)
        self.assertEqual(done["completion_policy"], HOLDER_ATTESTATION)
        _, messages = CONVERTER.chain_plan(self.project.root, item, SCHEMA)
        completion_at = next(index for index, message in enumerate(messages)
                             if message["body"]["kind"] == "completion")
        archive = replay_converted(messages[:completion_at + 1])
        inline_rows = inline_terminal_messages(messages)
        inline = replay_converted(inline_rows)
        self.assertEqual(inline, archive)
        self.assertEqual((inline["kind"], inline["status"], inline["rev"]),
                         ("completion", "done", 3))
        self.assertIn("proof_bundle", inline)
        self.assertEqual(hashlib.sha256(inline["proof_bundle"].encode("utf-8")).hexdigest(),
                         inline["proof"])
        with self.assertRaisesRegex(VIEW.ConversionError, "duplicate work completion"):
            replay_converted([*inline_rows, messages[completion_at]])

    def test_inline_terminal_verified_snapshot_replays_like_archive_completion(self):
        item = self.make_item("inline-snapshot", "Inline snapshot",
                              "Inline snapshot description", scope="Inline scope")
        self.store.transition(item, expected_rev=1, status="doing", actor="worker")
        snapshot = self.make_snapshot("inline-run")
        bind_delivery(self.project, item, snapshot["id"], expected_rev=2)
        self.store.transition(item, expected_rev=3, status="done", actor="worker",
                              reason="Finished", snapshot_id=snapshot["id"])
        _, messages = CONVERTER.chain_plan(self.project.root, item, SCHEMA)
        lookup = lambda key: {"id": snapshot["id"], "code_digest": snapshot["code_digest"]}
        archive = replay_converted(messages[:next(
            index + 1 for index, message in enumerate(messages)
            if message["body"]["kind"] == "completion")], snapshot_lookup=lookup)
        inline = replay_converted(inline_terminal_messages(messages),
                                  snapshot_lookup=lookup)
        self.assertEqual(inline, archive)
        self.assertEqual((inline["kind"], inline["status"], inline["rev"]),
                         ("completion", "done", 4))
        self.assertEqual(inline["snapshot"], snapshot["id"])
        self.assertNotIn("checks", inline)

    def test_maximum_size_holder_attestation_converts_and_replays(self):
        # A valid evidence object at the durable 65536-byte ceiling makes the
        # emitted bundle larger than that ceiling: it also carries the policy
        # and field names. Conversion and replay must both still accept it.
        text = self.file.read_text()
        marker = "maximum_evidence_bytes = 8192"
        self.assertIn(marker, text)
        self.file.write_text(text.replace(marker, "maximum_evidence_bytes = 65536", 1))
        self.configure_holder_attestation()

        overhead = len(canonical({"statement": ""}))
        evidence = {"statement": "a" * (MAX_EVIDENCE_BYTES - overhead)}
        self.assertEqual(len(canonical(evidence)), MAX_EVIDENCE_BYTES)

        item = self.make_item("view-max-attestation", "Maximum attestation",
                              "Maximum attestation description")
        self.store.transition(item, expected_rev=1, status="doing", actor="worker")
        done = self.store.transition(item, expected_rev=2, status="done", actor="worker",
                                     evidence=evidence)
        self.assertEqual(done["completion_policy"], HOLDER_ATTESTATION)
        result = self.convert_chain(item)
        self.assertEqual(result.returncode, 0, result.stderr)

        views = VIEW.project(self.messages(), SCHEMA)
        self.assertEqual(len(views), 1)
        view = views[0]
        bundle_bytes = view["proof_bundle"].encode("utf-8")
        self.assertGreater(len(bundle_bytes), MAX_EVIDENCE_BYTES)
        self.assertLessEqual(len(bundle_bytes), MAX_EVENT_BYTES)
        self.assertEqual(view["proof"], hashlib.sha256(bundle_bytes).hexdigest())
        bundle = json.loads(view["proof_bundle"])
        self.assertEqual(view["proof_bundle"], canonical(bundle).decode("utf-8"))
        self.assertEqual(bundle["completion_policy"], HOLDER_ATTESTATION)
        self.assertEqual(bundle["completion_evidence"], evidence)

    def test_cli_reads_wait_facts_from_fixture_storage(self):
        baseline = self.make_snapshot("before-change")
        (self.project.workspace / "change.txt").write_text("changed", encoding="utf-8")
        changed = self.make_snapshot("after-change")
        queue = self.project.kernel_queues
        observation = "Release installed"
        # The fact commits first even though its request timestamp is later.
        notice = queue.append("notices", {"body": observation}, "host",
                              now="2020-01-01T00:00:02+00:00")
        code = resolution_thread({"kind": "code_change", "digest": baseline["code_digest"]},
                                 {"snapshot_id": changed["id"], "code_digest": changed["code_digest"]})
        outside = resolution_thread({"kind": "outside_fact", "queue": "notices",
                                     "observation": observation},
                                    {"queue": "notices", "message_id": notice["id"]}, item=ITEM_B, seq=5)
        for event in code + outside:
            queue.append("work", event["body"], "role:worker", id=event["id"], refs=event["refs"],
                         now="2020-01-01T00:00:01+00:00")

        before = self.seed_fingerprint()
        self.assertFalse(queue.delivered("notices", notice["seq"], "operator"))
        result = self.view()
        self.assertEqual(result.returncode, 0, result.stderr)
        views = json.loads(result.stdout)["items"]
        self.assertEqual([(v["item"], v["status"], v["holder"]) for v in views],
                         [(item, "open", "role:worker") for item in (ITEM_A, ITEM_B)])
        self.assertEqual(self.seed_fingerprint(), before)
        self.assertFalse(queue.delivered("notices", notice["seq"], "operator"))

        pages = query_pages(self.context("worker"), item_query(
            ITEM_B, limit=2, select=("seq", "id", "author", "at", "removed", "message")))
        with self.assertRaisesRegex(VIEW.ConversionError, "source is unavailable"):
            VIEW.project_query_pages(pages, ITEM_B, SCHEMA)
        self.assertEqual(VIEW.project_query_pages(pages, ITEM_B, SCHEMA,
                                                message_lookup={notice["id"]: notice}.get), [views[1]])
        without_event_time = [
            (cursor, {**page, "rows": [
                {key: value for key, value in entry.items() if key != "at"}
                for entry in page["rows"]]})
            for cursor, page in pages
        ]
        with self.assertRaisesRegex(VIEW.ConversionError, "timestamp is unavailable"):
            VIEW.project_query_pages(without_event_time, ITEM_B, SCHEMA,
                                     message_lookup={notice["id"]: notice}.get)

    def test_cli_object_wait_liveness_reads_each_exact_index_once(self):
        queue = self.project.kernel_queues
        wait = {"kind": "object_resolved", "subject": {"type": "work_item", "id": ITEM_B}}

        def append(*events):
            for event in events:
                queue.append("work", event["body"], "role:worker", id=event["id"], refs=event["refs"])

        append(row("item", ITEM_A, 1, 1),
               row("transition", ITEM_A, 2, 2, status="blocked", holder="role:worker"),
               row("wait", ITEM_A, 2, 3, status="blocked", body=json.dumps(wait)))
        seed = row("item", ITEM_B, 1, 4)
        cases = (
            ("unknown", "target_thread_absent", ()),
            ("pending", "target_active", (seed,)),
            ("due", "target_terminal", (
                row("transition", ITEM_B, 2, 5, status="dropped", reason="Closed"),
            )),
        )
        args = ["--item", ITEM_A, "--object-wait-liveness"]
        with (patch.dict(os.environ, {"MIZU_CONFIG": str(self.file)}),
              patch.object(sys, "path", [str(VIEW_SCRIPT.parent), *sys.path]),
              patch.object(VIEW, "read_global_messages", side_effect=AssertionError("global scan")),
              patch.object(QueueStore, "read", side_effect=AssertionError("consuming read"))):
            for status, reason, events in cases:
                with self.subTest(status=status):
                    append(*events)
                    output, errors = io.StringIO(), io.StringIO()
                    with (patch.object(VIEW, "query_queue", wraps=query_queue) as queries,
                          contextlib.redirect_stdout(output), contextlib.redirect_stderr(errors)):
                        self.assertEqual(VIEW.main(["sample", *args]), 0, errors.getvalue())
                    self.assertEqual(errors.getvalue(), "")
                    self.assertEqual(json.loads(output.getvalue()), {
                        "project": "sample", "object_wait_liveness": {"status": status, "reason": reason}})
                    self.assertEqual([(c.args[1:], c.kwargs["query"]["scope"])
                                      for c in queries.call_args_list], [
                        (("work", "operator"), {"field": "body.item", "value": item})
                        for item in (ITEM_A, ITEM_B)])

        head_before = queue._stored_head("work")
        deliveries_before = {
            (seq, principal): queue.delivered("work", seq, principal)
            for seq in range(1, head_before + 1)
            for principal in ("operator", "role:worker", "host")
        }
        store_before = self.seed_fingerprint()
        due = self.view(*args)
        self.assertEqual(due.returncode, 0, due.stderr)
        self.assertEqual(due.stderr, "")
        self.assertEqual(json.loads(due.stdout), {
            "project": "sample",
            "object_wait_liveness": {"status": "due", "reason": "target_terminal"},
        })
        self.assertEqual(queue._stored_head("work"), head_before)
        self.assertEqual({
            (seq, principal): queue.delivered("work", seq, principal)
            for seq in range(1, head_before + 1)
            for principal in ("operator", "role:worker", "host")
        }, deliveries_before)
        self.assertEqual(self.seed_fingerprint(), store_before)

        queue.remove(seed["id"], "operator")
        refused = self.view(*args)
        self.assertEqual(refused.returncode, 1, refused.stderr)
        self.assertEqual(refused.stdout, "")
        self.assertTrue(refused.stderr.startswith("work_view: "), refused.stderr)
        self.assertIn("removed", refused.stderr)
        self.assertLessEqual(len(refused.stderr), 1024)

        # The original item view neither observes nor needs the target thread.
        legacy = self.view("--item", ITEM_A)
        self.assertEqual(legacy.returncode, 0, legacy.stderr)
        self.assertEqual(legacy.stderr, "")
        thread = VIEW.project_thread(lambda request: query_queue(
            queue, request["queue"], "operator", query=request["query"], cursor=request.get("cursor")), ITEM_A, SCHEMA)
        self.assertEqual(legacy.stdout, json.dumps(
            {"project": "sample", "thread": thread}, ensure_ascii=True, sort_keys=True, allow_nan=False) + "\n")

    def test_store_waiter_state_matches_object_wait_liveness(self):
        def blocked_waiter(key, target):
            waiter = self.make_item(key, key, key)
            self.store.transition(
                waiter, expected_rev=1, status="blocked", actor="worker",
                wait={"kind": "object_resolved",
                      "subject": {"type": "work_item", "id": target}},
                reason="Wait for target")
            return waiter

        pending_target = self.make_item("wait-pending-target", "Pending target",
                                        "Pending target")
        pending_waiter = blocked_waiter("wait-pending", pending_target)
        done_target = self.make_item("wait-done-target", "Done target", "Done target")
        done_waiter = blocked_waiter("wait-done", done_target)
        snapshot = self.make_snapshot("wait-done-run")
        bind_delivery(self.project, done_target, snapshot["id"])
        self.store.transition(done_target, expected_rev=3, status="done", actor="worker",
                              reason="Finished", snapshot_id=snapshot["id"])

        for item in (pending_waiter, pending_target, done_waiter, done_target):
            self.convert_chain_in_process(item)

        for waiter, target, expected in (
                (pending_waiter, pending_target,
                 {"status": "pending", "reason": "target_active"}),
                (done_waiter, done_target,
                 {"status": "due", "reason": "target_terminal"})):
            with self.subTest(status=expected["status"]):
                record = self.store.get(waiter)
                self.assertEqual(record["status"], "blocked")
                stored_wait = record["wait"]
                if isinstance(stored_wait, str):
                    stored_wait = json.loads(stored_wait)
                self.assertEqual(stored_wait, {
                    "kind": "object_resolved",
                    "subject": {"type": "work_item", "id": target}})
                self.assertEqual(self.store.get(target)["status"],
                                 "done" if expected["status"] == "due" else "open")
                result = self.view("--item", waiter, "--object-wait-liveness")
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(result.stderr, "")
                self.assertEqual(json.loads(result.stdout), {
                    "project": "sample", "object_wait_liveness": expected})

    def test_store_wait_state_matches_object_wait_resolution_plan(self):
        target = self.make_item("wait-plan-target", "Plan target", "Plan target")
        waiter = self.make_item("wait-plan-waiter", "Plan waiter", "Plan waiter")
        wait = {"kind": "object_resolved",
                "subject": {"type": "work_item", "id": target}}
        self.store.transition(waiter, expected_rev=1, status="blocked", actor="worker",
                              wait=wait, reason="Wait for target")
        snapshot = self.make_snapshot("wait-plan-run")
        bind_delivery(self.project, target, snapshot["id"])
        self.store.transition(target, expected_rev=3, status="done", actor="worker",
                              reason="Finished", snapshot_id=snapshot["id"])
        self.convert_chain_in_process(waiter)
        self.convert_chain_in_process(target)
        queue = self.project.kernel_queues
        head_before = queue._stored_head("work")
        waiter_before = self.store.get(waiter)
        target_before = self.store.get(target)

        result = self.view("--item", waiter, "--object-wait-resolution-plan")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stderr, "")
        output = json.loads(result.stdout)
        self.assertEqual(output["work_item_wait_resolution"], "reopen")
        plan = output["object_wait_resolution_plan"]
        bundle = json.loads(plan["body"]["proof_bundle"])
        self.assertEqual(bundle["wait_rev"], waiter_before["rev"])
        self.assertEqual(bundle["wait_digest"],
                         hashlib.sha256(canonical(wait)).hexdigest())
        self.assertEqual(bundle["evidence"]["event"], target)
        self.assertEqual(bundle["evidence"]["rev"], target_before["rev"])
        self.assertEqual(bundle["evidence"]["state"], target_before["status"])
        self.assertRegex(bundle["evidence"]["digest"], r"^[0-9a-f]{64}$")
        self.assertEqual(plan["body"]["rev"], waiter_before["rev"] + 1)
        self.assertEqual(plan["body"]["status"], "open")
        self.assertEqual(plan["body"]["holder"], "role:worker")
        self.assertEqual(plan["body"]["proof"],
                         hashlib.sha256(canonical(bundle)).hexdigest())
        self.assertEqual(len(plan["refs"]), 1)
        self.assertEqual(self.store.get(waiter), waiter_before)
        self.assertEqual(self.store.get(target), target_before)
        self.assertEqual(queue._stored_head("work"), head_before)

    def test_store_code_change_wait_matches_resolution_plan(self):
        waiter = self.make_item("code-plan-waiter", "Code waiter", "Code waiter")
        baseline_snapshot = self.make_snapshot("code-plan-baseline")
        baseline = baseline_snapshot["code_digest"]
        wait = {"kind": "code_change", "digest": baseline}
        self.store.transition(waiter, expected_rev=1, status="blocked", actor="worker",
                              wait={"kind": "code_change"}, reason="Wait for new code")
        (self.project.workspace / "wait-plan-change.py").write_text(
            "VALUE = 3\n", encoding="utf-8")
        snapshot = self.make_snapshot("code-plan-current")
        self.assertNotEqual(snapshot["code_digest"], baseline)
        self.convert_chain_in_process(waiter)
        queue = self.project.kernel_queues
        head_before = queue._stored_head("work")
        waiter_before = self.store.get(waiter)
        self.assertEqual(waiter_before["wait"], wait)

        result = self.view("--item", waiter, "--code-change-resolution-plan",
                           "--current-snapshot", snapshot["id"])
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stderr, "")
        output = json.loads(result.stdout)
        self.assertEqual(output["work_item_wait_resolution"], "reopen")
        plan = output["code_change_resolution_plan"]
        bundle = json.loads(plan["body"]["proof_bundle"])
        self.assertEqual(bundle["wait_rev"], waiter_before["rev"])
        self.assertEqual(bundle["wait_digest"],
                         hashlib.sha256(canonical(wait)).hexdigest())
        self.assertEqual(bundle["evidence"], {
            "snapshot_id": snapshot["id"],
            "code_digest": snapshot["code_digest"],
        })
        self.assertEqual(plan["body"]["rev"], waiter_before["rev"] + 1)
        self.assertEqual(plan["body"]["status"], "open")
        self.assertEqual(plan["body"]["holder"], "role:worker")
        self.assertEqual(plan["body"]["proof"],
                         hashlib.sha256(canonical(bundle)).hexdigest())
        self.assertEqual(len(plan["refs"]), 1)
        self.assertEqual(self.store.get(waiter), waiter_before)
        self.assertEqual(queue._stored_head("work"), head_before)

    def test_code_change_wait_plan_survives_store_retirement(self):
        waiter = self.make_item("code-retire-waiter", "Code retire waiter",
                                "Code retire waiter")
        baseline = self.make_snapshot("code-retire-baseline")["code_digest"]
        self.store.transition(waiter, expected_rev=1, status="blocked", actor="worker",
                              wait={"kind": "code_change"}, reason="Wait for new code")
        (self.project.workspace / "code-retire-change.py").write_text(
            "VALUE = 9\n", encoding="utf-8")
        snapshot = self.make_snapshot("code-retire-current")
        self.assertNotEqual(snapshot["code_digest"], baseline)
        self.convert_chain_in_process(waiter)

        args = ("--item", waiter, "--code-change-resolution-plan",
                "--current-snapshot", snapshot["id"])
        before = self.view(*args)
        self.assertEqual(before.returncode, 0, before.stderr)
        with retired_store(self.project):
            after = self.view(*args)

        self.assertEqual(after.returncode, 0, after.stderr)
        self.assertEqual(after.stderr, "")
        self.assertEqual((after.stdout, after.stderr),
                         (before.stdout, before.stderr))
        plan = json.loads(after.stdout)["code_change_resolution_plan"]
        bundle = json.loads(plan["body"]["proof_bundle"])
        self.assertEqual(bundle["evidence"], {
            "snapshot_id": snapshot["id"], "code_digest": snapshot["code_digest"]})

    def test_object_wait_userland_survives_store_retirement(self):
        target = self.make_item("wait-retire-target", "Retire target", "Retire target")
        waiter = self.make_item("wait-retire-waiter", "Retire waiter", "Retire waiter")
        self.store.transition(waiter, expected_rev=1, status="blocked", actor="worker",
                              wait={"kind": "object_resolved",
                                    "subject": {"type": "work_item", "id": target}},
                              reason="Wait for target")
        snapshot = self.make_snapshot("wait-retire-run")
        bind_delivery(self.project, target, snapshot["id"])
        self.store.transition(target, expected_rev=3, status="done", actor="worker",
                              reason="Finished", snapshot_id=snapshot["id"])
        self.convert_chain_in_process(waiter)
        self.convert_chain_in_process(target)

        liveness = ["--item", waiter, "--object-wait-liveness"]
        planning = ["--item", waiter, "--object-wait-resolution-plan"]
        before_liveness = self.view(*liveness)
        before_planning = self.view(*planning)
        self.assertEqual((before_liveness.returncode, before_planning.returncode), (0, 0),
                         before_liveness.stderr + before_planning.stderr)

        with retired_store(self.project):
            after_liveness = self.view(*liveness)
            after_planning = self.view(*planning)

        for before, after in ((before_liveness, after_liveness),
                              (before_planning, after_planning)):
            self.assertEqual(after.returncode, 0, after.stderr)
            self.assertEqual(after.stderr, "")
            self.assertEqual((after.stdout, after.stderr),
                             (before.stdout, before.stderr))
        self.assertEqual(json.loads(after_liveness.stdout)["object_wait_liveness"],
                         {"status": "due", "reason": "target_terminal"})

    def test_object_wait_replays_prior_outside_fact_through_trusted_lookups(self):
        declarations = parse_queues(QUEUES)
        queue = QueueStore(self.project.root, declarations)
        observation = "Release installed"
        outside_wait = {"kind": "outside_fact", "queue": "notices", "observation": observation}
        waiter_id, target_id, registration_waiter = ITEM_A, ITEM_B, ITEM_C

        def query(request):
            return query_queue(queue, request["queue"], "operator",
                               query=request["query"], cursor=request.get("cursor"))

        def append_work(body, refs=()):
            return queue.append("work", body, "role:worker", refs=list(refs))

        def work(item, title, kind, rev, status, *, refs=(), **fields):
            return append_work({"item": item, "title": title, "kind": kind,
                                "rev": rev, "status": status, **fields}, refs)

        snapshot_lookup = lambda key: self.project.snapshots.binding(key)
        message_lookup = lambda key: queue.message(key, "operator")

        pin = "a" * 32
        seed = work(waiter_id, "Waiter", "item", 1, "open")
        first = work(waiter_id, "Waiter", "transition", 2, "blocked",
                     refs=[seed["id"]], holder="role:worker", smoke_refs=[pin])
        outside_wait_row = work(waiter_id, "Waiter", "wait", 2, "blocked",
                                refs=[first["id"]], body=json.dumps(outside_wait))
        digest = hashlib.sha256(observation.encode("utf-8")).hexdigest()
        notice = queue.append("notices", {"body": observation, "outside_fact_digest": digest}, "host")

        with patch.object(sys, "path", [str(VIEW_SCRIPT.parent), *sys.path]):
            from work_object_liveness import observe_object_wait
            from work_object_waits import check_object_wait_registration
            from work_outside_fact_resolutions import build_outside_fact_resolution
            from work_transitions import transition_body
            from work_wait_resolutions import build_object_wait_resolution

            outside_plan = build_outside_fact_resolution(
                query, waiter_id, SCHEMA, declarations,
                snapshot_lookup=snapshot_lookup, message_lookup=message_lookup)
            self.assertEqual(outside_plan["refs"], [outside_wait_row["id"], notice["id"]])
            self.assertEqual(outside_plan["body"]["smoke_refs"], [pin])
            resolved = append_work(outside_plan["body"], outside_plan["refs"])

            current = VIEW.project_thread(
                query, waiter_id, SCHEMA, snapshot_lookup=snapshot_lookup,
                message_lookup=message_lookup)["item"]
            self.assertEqual(current["smoke_refs"], [pin])
            self.assertFalse(queue.delivered("notices", notice["seq"], "operator"))
            doing_body = transition_body(current, status="doing")
            doing_body["holder"] = "role:worker"
            doing = append_work(doing_body, [resolved["id"]])
            current = VIEW.project_thread(
                query, waiter_id, SCHEMA, snapshot_lookup=snapshot_lookup,
                message_lookup=message_lookup)["item"]
            blocked_body = transition_body(current, status="blocked")
            blocked_body["holder"] = "role:worker"
            blocked = append_work(blocked_body, [doing["id"]])

            snapshot = self.make_snapshot("object-wait-code-change")
            baseline = "0" * 64
            code_wait = {"kind": "code_change", "digest": baseline}
            target_seed = work(target_id, "Terminal target", "item", 1, "open")
            target_blocked = work(target_id, "Terminal target", "transition", 2, "blocked",
                                  refs=[target_seed["id"]], holder="role:worker")
            target_wait_row = work(target_id, "Terminal target", "wait", 2, "blocked",
                                   refs=[target_blocked["id"]], body=json.dumps(code_wait))
            target_current = VIEW.project_thread(query, target_id, SCHEMA)["item"]
            bundle = {"wait_rev": target_current["rev"],
                      "wait_digest": hashlib.sha256(canonical(code_wait)).hexdigest(),
                      "evidence": {"snapshot_id": snapshot["id"],
                                   "code_digest": snapshot["code_digest"]}}
            encoded = canonical(bundle)
            target_resolution_body = transition_body(
                target_current, status="open", reason=VIEW.WAIT_RESOLUTION_REASON)
            target_resolution_body.update(holder="role:worker",
                                          proof=hashlib.sha256(encoded).hexdigest(),
                                          proof_bundle=encoded.decode("utf-8"))
            target_resolution = append_work(target_resolution_body, [target_wait_row["id"]])
            target_current = VIEW.project_thread(
                query, target_id, SCHEMA, snapshot_lookup=snapshot_lookup)["item"]
            terminal_transition = append_work(
                transition_body(target_current, status="dropped", reason="Closed"),
                [target_resolution["id"]])

            object_wait = {"kind": "object_resolved",
                           "subject": {"type": "work_item", "id": target_id}}
            wait_row = work(waiter_id, "Waiter", "wait", 5, "blocked",
                            refs=[blocked["id"]], body=json.dumps(object_wait))
            work_rows = (seed, first, outside_wait_row, resolved, doing, blocked,
                         target_seed, target_blocked, target_wait_row, target_resolution,
                         terminal_transition, wait_row)
            watched = {("work", row["seq"], actor)
                       for row in work_rows for actor in ("operator", "role:worker")}
            watched.update({("notices", notice["seq"], actor)
                            for actor in ("operator", "role:worker")})
            before = {fact: queue.delivered(fact[0], fact[1], fact[2]) for fact in watched}

            # Registration, liveness and planning all replay both historical facts.
            proposed_wait = {"kind": "object_resolved",
                             "subject": {"type": "work_item", "id": waiter_id}}
            operations = (
                lambda **lookups: check_object_wait_registration(
                    query, registration_waiter, proposed_wait, SCHEMA, max_hops=4, **lookups),
                lambda **lookups: observe_object_wait(query, waiter_id, SCHEMA, **lookups),
                lambda **lookups: build_object_wait_resolution(query, waiter_id, SCHEMA, **lookups),
            )
            for operation in operations:
                with self.assertRaisesRegex(
                        VIEW.ConversionError, "outside-fact resolution fact source is unavailable"):
                    operation()
            for operation in operations:
                with self.assertRaises(VIEW.ConversionError):
                    operation(message_lookup=message_lookup)

            path = operations[0](snapshot_lookup=snapshot_lookup, message_lookup=message_lookup)
            self.assertEqual(path, [waiter_id, target_id])
            self.assertEqual(operations[1](snapshot_lookup=snapshot_lookup,
                                           message_lookup=message_lookup),
                             {"status": "due", "reason": "target_terminal"})
            planned = operations[2](snapshot_lookup=snapshot_lookup,
                                    message_lookup=message_lookup)
            self.assertEqual(planned["refs"], [wait_row["id"]])

            args = ["sample", "--item", waiter_id]
            fact_project = SimpleNamespace(
                kernel_queues=queue, config=SimpleNamespace(queues=declarations),
                snapshots=self.project.snapshots, settings={})
            with (patch.dict(os.environ, {"MIZU_CONFIG": str(self.file)}),
                  patch.object(sys, "path", [str(VIEW_SCRIPT.parent), *sys.path]),
                  patch("mizu.project.Project", return_value=fact_project),
                  patch.object(VIEW, "read_global_messages", side_effect=AssertionError("global scan")),
                  patch.object(QueueStore, "read", side_effect=AssertionError("consuming read")),
                  patch.object(QueueStore, "append", side_effect=AssertionError("queue write"))):
                for flag, key in (("--object-wait-liveness", "object_wait_liveness"),
                                  ("--object-wait-resolution-plan", "object_wait_resolution_plan")):
                    output, errors = io.StringIO(), io.StringIO()
                    with contextlib.redirect_stdout(output), contextlib.redirect_stderr(errors):
                        self.assertEqual(VIEW.main([*args, flag]), 0, errors.getvalue())
                    self.assertEqual(errors.getvalue(), "")
                    result = json.loads(output.getvalue())
                    if key == "object_wait_liveness":
                        self.assertEqual(result[key], {"status": "due", "reason": "target_terminal"})
                    else:
                        self.assertEqual(result[key], planned)

            self.assertEqual({fact: queue.delivered(fact[0], fact[1], fact[2]) for fact in watched}, before)

    def test_cli_outside_fact_liveness_uses_named_digest_index_without_delivery(self):
        observation = "Release installed"
        wait = {"kind": "outside_fact", "queue": "notices", "observation": observation}
        with tempfile.TemporaryDirectory() as root:
            queue = QueueStore(Path(root), parse_queues(QUEUES))
            events = (
                row("item", ITEM_A, 1, 1, author="role:worker"),
                row("transition", ITEM_A, 2, 2, status="blocked", holder="role:worker",
                    author="role:worker"),
                row("wait", ITEM_A, 2, 3, status="blocked", body=json.dumps(wait),
                    author="role:worker"),
            )
            for event in events:
                queue.append("work", event["body"], "role:worker", id=event["id"], refs=event["refs"])
            digest = hashlib.sha256(observation.encode("utf-8")).hexdigest()
            notice = queue.append("notices", {"body": observation, "outside_fact_digest": digest}, "host")
            before = {(queue_name, seq, actor): queue.delivered(queue_name, seq, actor)
                      for queue_name, seq in (("work", 1), ("work", 2), ("work", 3),
                                             ("notices", notice["seq"]))
                      for actor in ("operator", "role:worker")}
            project = SimpleNamespace(kernel_queues=queue, config=SimpleNamespace(queues=parse_queues(QUEUES)),
                                      snapshots=SimpleNamespace(binding=lambda _: None))
            with (patch.dict(os.environ, {"MIZU_CONFIG": str(self.file)}),
                  patch.object(sys, "path", [str(VIEW_SCRIPT.parent), *sys.path]),
                  patch("mizu.config.load", return_value=object()),
                  patch("mizu.project.Project", return_value=project),
                  patch.object(VIEW, "read_global_messages", side_effect=AssertionError("global scan")),
                  patch.object(QueueStore, "read", side_effect=AssertionError("consuming read")),
                  patch.object(QueueStore, "append", side_effect=AssertionError("queue write"))):
                output, errors = io.StringIO(), io.StringIO()
                with (patch.object(VIEW, "query_queue", wraps=query_queue) as queries,
                      contextlib.redirect_stdout(output), contextlib.redirect_stderr(errors)):
                    self.assertEqual(VIEW.main(["sample", "--item", ITEM_A,
                                                "--outside-fact-liveness"]), 0, errors.getvalue())
            self.assertEqual(errors.getvalue(), "")
            self.assertEqual(json.loads(output.getvalue()), {
                "project": "sample", "outside_fact_liveness": {
                    "status": "due", "reason": "single_due_match", "candidate": notice["id"]}})
            self.assertEqual([(call.args[1], call.args[2], call.kwargs["query"]["scope"])
                              for call in queries.call_args_list], [
                ("work", "operator", {"field": "body.item", "value": ITEM_A}),
                ("notices", "operator", {"field": "body.outside_fact_digest", "value": digest}),
            ])
            after = {(queue_name, seq, actor): queue.delivered(queue_name, seq, actor)
                     for queue_name, seq in (("work", 1), ("work", 2), ("work", 3),
                                            ("notices", notice["seq"]))
                     for actor in ("operator", "role:worker")}
            self.assertEqual(after, before)

    def test_cli_outside_fact_liveness_refuses_argument_conflicts(self):
        flag = "--outside-fact-liveness"
        conflicts = (("--catalog",), ("--status", "blocked"), ("--deliveries",),
                     ("--deliveries", "--deliveries-for", "role:worker"),
                     ("--pages", "64"), ("--object-wait-liveness",),
                     ("--object-wait-resolution-plan",))
        cases = [([], "requires --item"), *(
            (["--item", ITEM_A, *conflict], "cannot be combined") for conflict in conflicts)]
        for args, message in cases:
            with self.subTest(args=args), patch.object(VIEW, "declaration") as declaration:
                output, errors = io.StringIO(), io.StringIO()
                with contextlib.redirect_stdout(output), contextlib.redirect_stderr(errors):
                    self.assertEqual(VIEW.main(["sample", flag, *args]), 1)
                self.assertEqual(output.getvalue(), "")
                self.assertIn("work_view:", errors.getvalue())
                self.assertIn(message, errors.getvalue())
                declaration.assert_not_called()

    def test_cli_object_wait_resolution_plan_is_exact_and_non_consuming(self):
        queue = self.project.kernel_queues
        wait = {"kind": "object_resolved", "subject": {"type": "work_item", "id": ITEM_B}}
        target = row("item", ITEM_B, 1, 4)
        cases = (
            ("waiter thread absent", (), (ITEM_A,)),
            ("waiter is not blocked", (row("item", ITEM_A, 1, 1),), (ITEM_A,)),
            ("target thread absent", (
                row("transition", ITEM_A, 2, 2, status="blocked", holder="role:worker"),
                row("wait", ITEM_A, 2, 3, status="blocked", body=json.dumps(wait)),
            ), (ITEM_A, ITEM_B)),
            ("target is not terminal", (target,), (ITEM_A, ITEM_B)),
            (None, (
                row("transition", ITEM_B, 2, 5, status="dropped", reason="Closed"),
            ), (ITEM_A, ITEM_B)),
        )

        def query(request):
            return query_queue(queue, request["queue"], "operator",
                               query=request["query"], cursor=request.get("cursor"))

        args = ["--item", ITEM_A, "--object-wait-resolution-plan"]
        with (patch.dict(os.environ, {"MIZU_CONFIG": str(self.file)}),
              patch.object(sys, "path", [str(VIEW_SCRIPT.parent), *sys.path]),
              patch.object(VIEW, "read_global_messages", side_effect=AssertionError("global scan")),
              patch.object(QueueStore, "read", side_effect=AssertionError("consuming scan"))):
            from work_wait_resolutions import build_object_wait_resolution

            for refusal, events, items in cases:
                with self.subTest(refusal=refusal):
                    for event in events:
                        queue.append("work", event["body"], "role:worker", id=event["id"], refs=event["refs"])
                    head = queue._stored_head("work")
                    output, errors = io.StringIO(), io.StringIO()
                    with (patch.object(VIEW, "query_queue", wraps=query_queue) as queries,
                          contextlib.redirect_stdout(output), contextlib.redirect_stderr(errors)):
                        code = VIEW.main(["sample", *args])
                    if refusal is None:
                        self.assertEqual(code, 0, errors.getvalue())
                        self.assertEqual(errors.getvalue(), "")
                        plan = build_object_wait_resolution(query, ITEM_A, SCHEMA)
                        self.assertEqual(json.loads(output.getvalue()), {
                            "project": "sample", "work_item_wait_resolution": "reopen",
                            "object_wait_resolution_plan": plan})
                    else:
                        self.assertEqual(code, 1, errors.getvalue())
                        self.assertEqual(output.getvalue(), "")
                        self.assertIn(refusal, errors.getvalue())
                    self.assertEqual([(c.args[1:], c.kwargs["query"]["scope"])
                                      for c in queries.call_args_list], [
                        (("work", "operator"), {"field": "body.item", "value": item}) for item in items])
                    self.assertEqual(queue._stored_head("work"), head)

        self.assertEqual(VIEW.project_thread(query, ITEM_A, SCHEMA)["item"]["status"], "blocked")
        settings_path = self.project.root / "project.toml"
        original_settings = settings_path.read_text(encoding="utf-8")
        self.assertNotIn("work_item_wait_resolution", original_settings)
        try:
            settings_path.write_text('work_item_wait_resolution = "manual"\n' + original_settings,
                                    encoding="utf-8")
            manual = self.view(*args)
        finally:
            settings_path.write_text(original_settings, encoding="utf-8")
        self.assertEqual(manual.returncode, 0, manual.stderr)
        self.assertEqual(manual.stderr, "")
        manual_output = json.loads(manual.stdout)
        self.assertEqual(manual_output["work_item_wait_resolution"], "manual")
        self.assertEqual(manual_output["object_wait_resolution_plan"], plan)
        self.assertEqual(VIEW.project_thread(query, ITEM_A, SCHEMA)["item"]["status"], "blocked")
        for seq in range(1, 7):
            self.assertFalse(queue.delivered("work", seq, "operator"))

        queue.remove(target["id"], "operator")
        refused = self.view(*args)
        self.assertEqual(refused.returncode, 1, refused.stderr)
        self.assertEqual(refused.stdout, "")
        self.assertIn("removed", refused.stderr)

    def test_cli_code_change_resolution_plan_binds_current_snapshot_without_writing(self):
        snapshot = self.make_snapshot("code-change-resolution-plan")
        queue = self.project.kernel_queues
        wait = {"kind": "code_change", "digest": "f" * 64}
        events = [
            row("item", ITEM_A, 1, 1, author="role:worker"),
            row("transition", ITEM_A, 2, 2, author="role:worker",
                status="blocked", holder="role:worker"),
            row("wait", ITEM_A, 2, 3, author="role:worker", status="blocked",
                body=canonical(wait).decode("utf-8")),
        ]
        stored = [queue.append("work", event["body"], "role:worker", id=event["id"],
                               refs=event["refs"], now=event_time(event["seq"]))
                  for event in events]
        head_before = queue._stored_head("work")
        deliveries_before = {
            (seq, principal): queue.delivered("work", seq, principal)
            for seq in range(1, head_before + 1)
            for principal in ("operator", "role:worker", "host")
        }
        delivery_root = self.project.root / "queues" / "work" / "delivery"
        delivery_files_before = {path: path.read_bytes() for path in delivery_root.rglob("*.json")}
        store_before = self.seed_fingerprint()

        output = self.view("--item", ITEM_A, "--code-change-resolution-plan",
                           "--current-snapshot", snapshot["id"])

        self.assertEqual(output.returncode, 0, output.stderr)
        self.assertEqual(output.stderr, "")
        report = json.loads(output.stdout)
        self.assertEqual(report["project"], "sample")
        self.assertEqual(report["work_item_wait_resolution"], "reopen")
        plan = report["code_change_resolution_plan"]
        self.assertEqual(plan["refs"], [stored[-1]["id"]])
        body = plan["body"]
        self.assertEqual((body["item"], body["rev"], body["status"], body["holder"]),
                         (ITEM_A, 3, "open", "role:worker"))
        self.assertEqual(body["reason"], "mizu:wait-resolution-v1")
        bundle = json.loads(body["proof_bundle"])
        self.assertEqual(bundle["wait_rev"], 2)
        self.assertEqual(bundle["wait_digest"], hashlib.sha256(canonical(wait)).hexdigest())
        self.assertEqual(bundle["evidence"], {
            "snapshot_id": snapshot["id"], "code_digest": snapshot["code_digest"]})
        self.assertEqual(hashlib.sha256(canonical(bundle)).hexdigest(), body["proof"])
        self.assertNotEqual(snapshot["code_digest"], wait["digest"])
        self.assertEqual(queue._stored_head("work"), head_before)
        self.assertEqual({
            (seq, principal): queue.delivered("work", seq, principal)
            for seq in range(1, head_before + 1)
            for principal in ("operator", "role:worker", "host")
        }, deliveries_before)
        self.assertEqual({path: path.read_bytes() for path in delivery_root.rglob("*.json")},
                         delivery_files_before)
        self.assertEqual(self.seed_fingerprint(), store_before)

    def test_cli_outside_fact_liveness_and_resolution_plan_bind_notice_without_writing(self):
        # Enable the documented optional digest index on this temporary project's
        # notices queue so the process exercises the configured lookup path.
        config_text = self.file.read_text(encoding="utf-8")
        old_notices = '''[queues.notices]         # operator and host facts for the roles
write = ["operator", "host"]
read = ["role:*", "operator"]
wake = ["role:worker"]
[queues.notices.schema]
body = {type = "string", max = 16384, required = true}
'''
        indexed_notices = '''[queues.notices]         # operator and host facts for the roles
write = ["operator", "host"]
read = ["role:*", "operator"]
wake = ["role:worker"]
query_indexes = ["outside_fact_digest"]
[queues.notices.schema]
body = {type = "string", max = 16384, required = true}
outside_fact_digest = {type = "digest"}
'''
        self.assertEqual(config_text.count(old_notices), 1)
        self.file.write_text(config_text.replace(old_notices, indexed_notices),
                             encoding="utf-8")
        self.config = load(self.file)
        self.project = Project(self.config, self.project.name)

        queue = self.project.kernel_queues
        observation = "Release installed"
        wait = {"kind": "outside_fact", "queue": "notices", "observation": observation}
        events = [
            row("item", ITEM_A, 1, 1, author="role:worker"),
            row("transition", ITEM_A, 2, 2, author="role:worker",
                status="blocked", holder="role:worker"),
            row("wait", ITEM_A, 2, 3, author="role:worker", status="blocked",
                body=canonical(wait).decode("utf-8")),
        ]
        stored = [queue.append("work", event["body"], "role:worker", id=event["id"],
                               refs=event["refs"], now=event_time(event["seq"]))
                  for event in events]
        digest = hashlib.sha256(observation.encode("utf-8")).hexdigest()
        notice = queue.append("notices", {
            "body": observation, "outside_fact_digest": digest}, "host")
        heads_before = {name: queue._stored_head(name) for name in ("work", "notices")}
        actors = {"work": ("operator", "role:worker", "host"),
                  "notices": ("operator", "role:worker")}

        def deliveries():
            return {(name, seq, actor): queue.delivered(name, seq, actor)
                    for name, head in heads_before.items()
                    for seq in range(1, head + 1) for actor in actors[name]}

        deliveries_before = deliveries()
        store_before = self.seed_fingerprint()
        output = self.view("--item", ITEM_A, "--outside-fact-resolution-plan")

        self.assertEqual(output.returncode, 0, output.stderr)
        self.assertEqual(output.stderr, "")
        report = json.loads(output.stdout)
        self.assertEqual(report["project"], "sample")
        self.assertEqual(report["work_item_wait_resolution"], "reopen")
        plan = report["outside_fact_resolution_plan"]
        self.assertEqual(plan["refs"], [stored[-1]["id"], notice["id"]])
        body = plan["body"]
        self.assertEqual((body["item"], body["rev"], body["status"], body["holder"]),
                         (ITEM_A, 3, "open", "role:worker"))
        self.assertEqual(body["reason"], "mizu:wait-resolution-v1")
        bundle = json.loads(body["proof_bundle"])
        self.assertEqual(bundle["wait_rev"], 2)
        self.assertEqual(bundle["wait_digest"], hashlib.sha256(canonical(wait)).hexdigest())
        self.assertEqual(bundle["evidence"], {"queue": "notices", "message_id": notice["id"]})
        self.assertEqual(hashlib.sha256(canonical(bundle)).hexdigest(), body["proof"])
        liveness = self.view("--item", ITEM_A, "--outside-fact-liveness")
        self.assertEqual(liveness.returncode, 0, liveness.stderr)
        self.assertEqual(liveness.stderr, "")
        self.assertEqual(json.loads(liveness.stdout), {
            "project": "sample",
            "outside_fact_liveness": {
                "status": "due", "reason": "single_due_match", "candidate": notice["id"]},
        })
        self.assertEqual({name: queue._stored_head(name) for name in heads_before}, heads_before)
        self.assertEqual(deliveries(), deliveries_before)
        self.assertEqual(self.seed_fingerprint(), store_before)
        thread = VIEW.project_thread(
            lambda request: query_queue(queue, request["queue"], "operator",
                                        query=request["query"], cursor=request.get("cursor")),
            ITEM_A, SCHEMA, message_lookup=lambda key: queue.message(key, "operator"))
        self.assertEqual(thread["item"]["status"], "blocked")

    def test_queue_replay_of_result_resolution_does_not_mutate_the_work_store_or_deliver_result(self):
        self.make_item("legacy", "Legacy work", "Unrelated authoritative item")
        queue = self.project.kernel_queues
        queue.queues.update(parse_queues({RESULTS: QUEUES[RESULTS],
                                         "work_wait_result_acks": QUEUES["work_wait_result_acks"]}))
        # An escaped and multibyte detail at the byte limit fits because the proof
        # embeds the parsed object, not a second JSON string or result envelope.
        padding = MAX_DETAIL - len(canonical({"fixture": ""}))
        detail = {"fixture": 'é"' * (padding // 4) + "x" * (padding % 4)}
        self.assertEqual(len(canonical(detail)), 131072)
        events, result = result_resolution_thread("ci", "ci", detail)
        bundle = events[-1]["body"]["proof_bundle"]
        self.assertLessEqual(len(bundle.encode("utf-8")), VIEW.MAX_EVENT_BYTES)
        for event in events[:-1] + [result, events[-1]]:
            queue.append(event["queue"], event["body"], event["author"], id=event["id"], refs=event["refs"])
        result_row = queue.message(result["id"], "host")
        before = self.seed_fingerprint()
        ctx = self.context("worker")
        delivered_before = ctx.message_acks.delivered.copy()

        def replay():
            # Replay receives the complete query response (before transport paging).
            return VIEW.project_thread(lambda args: ctx.dispatch("queue_query", args), ITEM_A, SCHEMA,
                                       message_lookup=lambda key: queue.message(key, "role:worker"))["item"]

        view = replay()
        self.assertEqual((view["status"], view["rev"]), ("open", 3))
        self.assertEqual(view["wait_resolution"]["evidence"]["detail"], detail)
        self.assertFalse(queue.delivered(RESULTS, result_row["seq"], "role:worker"))
        queue.remove(result["id"], "host")
        self.assertEqual(replay(), view)
        self.assertEqual(self.seed_fingerprint(), before)
        self.assertEqual(ctx.message_acks.delivered, delivered_before)

    def test_outside_fact_cannot_prove_resolution_committed_before_it(self):
        queue = self.project.kernel_queues
        message_id = "a" * 32
        wait = {"kind": "outside_fact", "queue": "notices", "observation": "Release installed"}
        *history, resolution = resolution_thread(wait, {"queue": "notices", "message_id": message_id})
        for event in history:
            queue.append("work", event["body"], "role:worker", id=event["id"], refs=event["refs"],
                         now=event["at"])

        def resolve(refs):
            queue.append("work", resolution["body"], "role:worker", id=resolution["id"],
                         refs=refs, now=resolution["at"])

        queue_lock = queue._locked

        @contextlib.contextmanager
        def commit_resolution_first():
            # Pause the notice append at shared-lock entry, after sampling its
            # request time. The resolution gets the real lock first.
            clock.return_value = event_time(5)
            with patch.object(queue, "_locked", queue_lock):
                with self.assertRaisesRegex(Denied, "not a message the actor may read"):
                    resolve(resolution["refs"])
                resolve(resolution["refs"][:-1])
            with queue_lock():
                yield

        with patch("mizu.kernel.queues.clock", return_value=event_time(3)) as clock:
            with patch.object(queue, "_locked", commit_resolution_first):
                notice = queue.append("notices", {"body": wait["observation"]}, "host", id=message_id)
        committed_resolution = queue.message(resolution["id"], "role:worker")
        self.assertLess(notice["at"], committed_resolution["at"])
        result = self.view()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("lacks its matching message reference", result.stderr)

    def test_delivery_diagnostic_reports_only_operator_facts_without_consuming(self):
        queue = self.project.kernel_queues
        self.make_item("delivery-diagnostic-retirement", "Store-only item", "No queue events")
        seed = row("item", ITEM_A, 1, 1)
        tail = row("transition", ITEM_A, 2, 2, status="doing", holder="role:worker")
        other = row("item", ITEM_B, 1, 3)
        for event in (seed, tail, other):
            queue.append("work", event["body"], "role:worker", id=event["id"], refs=event["refs"])
        credited = queue.read("work", "operator", limit=1, unit="fixture")
        self.assertEqual([event["id"] for event in credited["messages"]], [seed["id"]])
        worker_read = queue.read("work", "role:worker", cursor=seed["seq"],
                                 limit=1, unit="fixture")
        self.assertEqual([event["id"] for event in worker_read["messages"]], [tail["id"]])
        self.assertTrue(queue.delivered("work", tail["seq"], "role:worker"))
        delivery = self.project.root / "queues" / "work" / "delivery"
        before = {path: path.read_bytes() for path in delivery.rglob("*.json")}
        self.assertIn("role_worker.json", {path.name for path in before if int(path.parent.name) == 2})
        default = self.view("--item", ITEM_A)
        self.assertEqual(default.returncode, 0, default.stderr)
        self.assertEqual(json.loads(default.stdout).keys(), {"project", "thread"})

        default_output = json.loads(default.stdout)
        diagnostic = self.view("--item", ITEM_A, "--deliveries")
        self.assertEqual(diagnostic.returncode, 0, diagnostic.stderr)
        rendered = json.loads(diagnostic.stdout)
        self.assertEqual(rendered, {
            "project": "sample", "thread": default_output["thread"], "deliveries": {
                "actor": "operator", "coverage": "selected_thread_events_only", "events": [
                    {"id": seed["id"], "delivered": True},
                    {"id": tail["id"], "delivered": False},
                ],
            },
        })
        self.assertEqual({path: path.read_bytes() for path in delivery.rglob("*.json")}, before)
        views = (("--item", ITEM_A, "--deliveries"),)
        before_retirement = [self.view(*args) for args in views]
        with retired_store(self.project):
            retired = [self.view(*args) for args in views]
        for args, current, after in zip(views, before_retirement, retired):
            with self.subTest(args=args):
                self.assertEqual(after.returncode, current.returncode, after.stderr)
                self.assertEqual(json.loads(after.stdout), json.loads(current.stdout))
        # The next real operator read still receives the worker-only event.
        next_read = queue.read("work", "operator", limit=1, unit="fixture")
        self.assertEqual([event["id"] for event in next_read["messages"]], [tail["id"]])

    def test_delivery_diagnostic_refuses_corrupt_own_fact(self):
        queue = self.project.kernel_queues
        seed = row("item", ITEM_A, 1, 1)
        queue.append("work", seed["body"], "role:worker", id=seed["id"])
        queue.read("work", "operator", limit=1, unit="fixture")
        delivery = self.project.root / "queues" / "work" / "delivery"
        fact, = delivery.rglob("operator.json")
        pointer = self.project.root / "queues" / "ids" / (seed["id"] + ".json")
        for path, content, error in (
            (fact, "{}", "Corrupt delivery record"),
            (pointer, None, "conflicting work delivery evidence"),
        ):
            with self.subTest(error=error):
                original = path.read_bytes()
                if content is None:
                    path.unlink()
                else:
                    path.write_text(content, encoding="utf-8")
                try:
                    result = self.view("--item", ITEM_A, "--deliveries")
                    self.assertEqual(result.returncode, 1)
                    self.assertEqual(result.stdout, "")
                    self.assertIn(error, result.stderr)
                finally:
                    path.write_bytes(original)

    def test_audit_deliveries_reports_granted_target_without_consuming(self):
        queue = self.project.kernel_queues
        self.make_item("audit-target-retirement", "Store-only item", "No queue events")
        seed = row("item", ITEM_A, 1, 1)
        tail = row("transition", ITEM_A, 2, 2, status="doing", holder="role:worker")
        other = row("item", ITEM_B, 1, 3)
        for event in (seed, tail, other):
            queue.append("work", event["body"], "role:worker", id=event["id"], refs=event["refs"])
        queue.read("work", "operator", limit=1, unit="fixture")
        queue.read("work", "role:worker", cursor=seed["seq"], limit=1, unit="fixture")
        delivery = self.project.root / "queues" / "work" / "delivery"
        before = {path: path.read_bytes() for path in delivery.rglob("*.json")}
        default = self.view("--item", ITEM_A, "--deliveries")
        self.assertEqual(default.returncode, 0, default.stderr)
        own = json.loads(default.stdout)["deliveries"]
        self.assertEqual(own["actor"], "operator")
        self.assertNotIn("target", own)
        self.assertEqual([entry["delivered"] for entry in own["events"]], [True, False])
        audited = self.view("--item", ITEM_A, "--deliveries",
                            "--deliveries-for", "role:worker")
        self.assertEqual(audited.returncode, 0, audited.stderr)
        rendered = json.loads(audited.stdout)
        # Exact-thread anchoring: only the selected item's two events.
        self.assertEqual(rendered["project"], "sample")
        self.assertEqual(rendered["thread"], json.loads(default.stdout)["thread"])
        # Appends credit their role:worker author, so the worker has both
        # events while the operator has only the seed: the tail distinguishes
        # the principals and the unrelated item stays excluded.
        self.assertEqual(rendered["deliveries"], {
            "actor": "operator", "target": "role:worker",
            "authorization": "delivery_audit",
            "coverage": "selected_thread_events_only", "events": [
                {"id": seed["id"], "delivered": True},
                {"id": tail["id"], "delivered": True},
            ],
        })
        self.assertNotEqual(rendered["deliveries"]["events"], own["events"])
        # Non-consuming: no delivery fact was created and the next real
        # operator read still receives the worker-only event.
        self.assertEqual({path: path.read_bytes() for path in delivery.rglob("*.json")}, before)
        with retired_store(self.project):
            retired_default = self.view("--item", ITEM_A, "--deliveries")
            retired_audited = self.view("--item", ITEM_A, "--deliveries",
                                        "--deliveries-for", "role:worker")
        self.assertEqual(json.loads(retired_default.stdout), json.loads(default.stdout))
        self.assertEqual(json.loads(retired_audited.stdout), rendered)
        next_read = queue.read("work", "operator", limit=1, unit="fixture")
        self.assertEqual([event["id"] for event in next_read["messages"]], [tail["id"]])

    def test_audit_delivery_with_no_configured_targets_preserves_own_facts(self):
        config = self.file.read_text(encoding="utf-8")
        grant = ('[queues.work.delivery_audit] # operator may inspect worker delivery facts, read-only\n'
                 'operator = ["role:worker"]\n')
        self.assertEqual(config.count(grant), 1)
        self.file.write_text(config.replace(grant, "", 1), encoding="utf-8")
        self.config = load(self.file)
        self.project = Project(self.config, self.project.name)
        self.store = self.project.work_items
        queue = self.project.kernel_queues
        seed = row("item", ITEM_A, 1, 1)
        tail = row("transition", ITEM_A, 2, 2, status="doing", holder="role:worker")
        for event in (seed, tail):
            queue.append("work", event["body"], "role:worker", id=event["id"], refs=event["refs"])
        queue.read("work", "operator", limit=1, unit="fixture")
        # The worker has a delivery fact for its appended tail, but without a
        # configured target the audit reports only the operator's own facts.
        self.assertTrue(queue.delivered("work", tail["seq"], "role:worker"))
        delivery = self.project.root / "queues" / "work" / "delivery"
        before = {path: path.read_bytes() for path in delivery.rglob("*.json")}
        heads = {"work": queue._stored_head("work")}
        records = self.store.current_items()

        result = self.view("--item", ITEM_A, "--deliveries", "--delivery-audit")
        self.assertEqual(result.returncode, 0, result.stderr)
        rendered = json.loads(result.stdout)
        self.assertEqual(rendered["deliveries"], {
            "actor": "operator", "authorization": "delivery_audit",
            "coverage": "selected_thread_events_and_configured_targets_only",
            "source_coverage_proved": False,
            "events": [
                {"id": seed["id"], "delivered": True},
                {"id": tail["id"], "delivered": False},
            ],
            "targets": [],
        })
        self.assertNotIn("acknowledg", result.stdout.lower())
        self.assertEqual({path: path.read_bytes() for path in delivery.rglob("*.json")}, before)
        self.assertEqual({name: queue._stored_head(name) for name in heads}, heads)
        self.assertEqual(self.store.current_items(), records)
        # The report did not consume the operator's next eligible read.
        next_read = queue.read("work", "operator", limit=1, unit="fixture")
        self.assertEqual([event["id"] for event in next_read["messages"]], [tail["id"]])

    def test_audit_all_configured_delivery_targets_without_consuming(self):
        config = self.file.read_text(encoding="utf-8")
        grant = 'operator = ["role:worker"]\n'
        self.assertEqual(config.count(grant), 1)
        configured = config.replace(
            grant, 'operator = ["role:worker", "role:auditor"]\n', 1)
        self.file.write_text(configured, encoding="utf-8")
        self.config = load(self.file)
        self.project = Project(self.config, self.project.name)
        self.store = self.project.work_items
        queue = self.project.kernel_queues
        seed = row("item", ITEM_A, 1, 1)
        tail = row("transition", ITEM_A, 2, 2, status="doing", holder="role:worker")
        for event in (seed, tail):
            queue.append("work", event["body"], "role:worker", id=event["id"], refs=event["refs"])
        queue.read("work", "operator", limit=1, unit="fixture")
        queue.read("work", "role:auditor", limit=1, unit="fixture")
        delivery = self.project.root / "queues" / "work" / "delivery"
        before = {path: path.read_bytes() for path in delivery.rglob("*.json")}
        heads = {name: queue._stored_head(name) for name in ("work",)}
        records = self.store.current_items()

        result = self.view("--item", ITEM_A, "--deliveries", "--delivery-audit")
        self.assertEqual(result.returncode, 0, result.stderr)
        rendered = json.loads(result.stdout)
        deliveries = rendered["deliveries"]
        def expected_events(*values):
            return [{"id": event["id"], "delivered": delivered}
                    for event, delivered in zip((seed, tail), values)]
        self.assertEqual(deliveries, {
            "actor": "operator", "authorization": "delivery_audit",
            "coverage": "selected_thread_events_and_configured_targets_only",
            "source_coverage_proved": False,
            "events": expected_events(True, False),
            "targets": [
                {"target": "role:auditor", "events": expected_events(True, False)},
                {"target": "role:worker", "events": expected_events(True, True)},
            ],
        })
        single = self.view("--item", ITEM_A, "--deliveries",
                           "--deliveries-for", "role:auditor")
        self.assertEqual(single.returncode, 0, single.stderr)
        self.assertEqual(json.loads(single.stdout)["deliveries"], {
            "actor": "operator", "target": "role:auditor",
            "authorization": "delivery_audit",
            "coverage": "selected_thread_events_only",
            "events": expected_events(True, False),
        })
        self.assertEqual({path: path.read_bytes() for path in delivery.rglob("*.json")}, before)
        self.assertEqual({name: queue._stored_head(name) for name in heads}, heads)
        self.assertEqual(self.store.current_items(), records)

        missing_deliveries = self.view("--item", ITEM_A, "--delivery-audit")
        self.assertEqual(missing_deliveries.returncode, 1)
        self.assertEqual(missing_deliveries.stdout, "")
        self.assertIn("requires --deliveries", missing_deliveries.stderr)
        mixed_audits = self.view("--item", ITEM_A, "--deliveries", "--delivery-audit",
                                 "--deliveries-for", "role:worker")
        self.assertEqual(mixed_audits.returncode, 1)
        self.assertEqual(mixed_audits.stdout, "")
        self.assertIn("cannot be combined", mixed_audits.stderr)

        read_grant = 'read = ["role:*", "operator", "host"]\n'
        self.assertEqual(configured.count(read_grant), 1)
        unreadable = configured.replace(
            read_grant, 'read = ["operator", "host", "role:worker"]\n', 1)
        self.file.write_text(unreadable, encoding="utf-8")
        try:
            denied = self.view("--item", ITEM_A, "--deliveries", "--delivery-audit")
            self.assertEqual(denied.returncode, 1)
            self.assertEqual(denied.stdout, "")
            self.assertIn("requires queue read access", denied.stderr)
        finally:
            self.file.write_text(config, encoding="utf-8")
        self.assertEqual({path: path.read_bytes() for path in delivery.rglob("*.json")}, before)

    def test_audit_deliveries_denies_unauthorized_target_without_leakage(self):
        queue = self.project.kernel_queues
        seed = row("item", ITEM_A, 1, 1)
        tail = row("transition", ITEM_A, 2, 2, status="doing", holder="role:worker")
        for event in (seed, tail):
            queue.append("work", event["body"], "role:worker", id=event["id"], refs=event["refs"])
        queue.read("work", "operator", limit=1, unit="fixture")
        queue.read("work", "role:worker", cursor=seed["seq"], limit=1, unit="fixture")
        delivery = self.project.root / "queues" / "work" / "delivery"
        before = {path: path.read_bytes() for path in delivery.rglob("*.json")}
        # role:auditor can read work but is not in the work delivery_audit map.
        denied = self.view("--item", ITEM_A, "--deliveries",
                           "--deliveries-for", "role:auditor")
        self.assertNotEqual(denied.returncode, 0)
        self.assertEqual(denied.stdout, "")
        self.assertIn("is not authorized", denied.stderr)
        self.assertEqual({path: path.read_bytes() for path in delivery.rglob("*.json")}, before)
        # Invalid combinations default to no cross-principal visibility.
        for args in (["--item", ITEM_A, "--deliveries-for", "role:worker"],
                     ["--item", ITEM_A, "--deliveries", "--deliveries-for", "operator"],
                     ["--catalog", "--item", ITEM_A, "--deliveries",
                      "--deliveries-for", "role:worker"]):
            with self.subTest(args=args):
                result = self.view(*args)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(result.stdout, "")
                self.assertIn("work_view:", result.stderr)
        # An audit target must also have queue read access, independently of
        # the explicit delivery_audit mapping.
        config = self.file.read_text(encoding="utf-8")
        target_read = 'read = ["role:*", "operator", "host"]\n'
        worker_wake = 'wake = ["role:worker"]\n'
        header = config.index("[queues.work]")
        start = config.rfind("\n", 0, header) + 1
        end = config.index("\n[", header)
        work_config = config[start:end]
        self.assertEqual(work_config.count(target_read), 1)
        self.assertEqual(work_config.count(worker_wake), 1)
        work_config = work_config.replace(
            target_read, 'read = ["operator", "host", "role:auditor"]\n', 1)
        work_config = work_config.replace(worker_wake, 'wake = ["role:auditor"]\n', 1)
        self.file.write_text(config[:start] + work_config + config[end:], encoding="utf-8")
        try:
            unreadable = self.view("--item", ITEM_A, "--deliveries",
                                   "--deliveries-for", "role:worker")
            self.assertEqual(unreadable.returncode, 1)
            self.assertEqual(unreadable.stdout, "")
            self.assertIn("requires queue read access", unreadable.stderr)
            self.assertEqual({path: path.read_bytes() for path in delivery.rglob("*.json")}, before)
        finally:
            self.file.write_text(config, encoding="utf-8")
        # The unchanged default still reports only the requester's own facts.
        default = self.view("--item", ITEM_A, "--deliveries")
        self.assertEqual(default.returncode, 0, default.stderr)
        self.assertNotIn("target", json.loads(default.stdout)["deliveries"])
        missing_thread = self.view("--item", "wi_" + "c" * 32, "--deliveries",
                                   "--deliveries-for", "role:worker")
        self.assertEqual(missing_thread.returncode, 1)
        self.assertEqual(missing_thread.stdout, "")
        self.assertIn("thread evidence unavailable", missing_thread.stderr)

    def test_audit_target_corrupt_fact_refuses_selected_and_global_reports(self):
        queue = self.project.kernel_queues
        seed = row("item", ITEM_A, 1, 1)
        tail = row("transition", ITEM_A, 2, 2, status="doing", holder="role:worker")
        for event in (seed, tail):
            queue.append("work", event["body"], "role:worker", id=event["id"], refs=event["refs"])
        queue.read("work", "operator", limit=1, unit="fixture")
        delivery = self.project.root / "queues" / "work" / "delivery"
        target_fact = delivery / f"{tail['seq']:020d}" / "role_worker.json"
        self.assertTrue(target_fact.is_file())
        target_fact.write_text("{}", encoding="utf-8")
        before = {path: path.read_bytes() for path in delivery.rglob("*.json")}
        heads = {"work": queue._stored_head("work")}
        records = self.store.current_items()

        for label, args in (
                ("selected", ("--item", ITEM_A, "--deliveries", "--delivery-audit")),
                ("global", ("--global-delivery-audit",)),
                ("global summary", ("--global-delivery-audit", "--summary-only"))):
            with self.subTest(mode=label):
                result = self.view(*args)
                self.assertEqual(result.returncode, 1)
                self.assertEqual(result.stdout, "")
                self.assertIn("Corrupt delivery record", result.stderr)
                self.assertEqual(
                    {path: path.read_bytes() for path in delivery.rglob("*.json")}, before)
                self.assertEqual({name: queue._stored_head(name) for name in heads}, heads)
                self.assertEqual(self.store.current_items(), records)

        # Neither failed audit advanced the operator's real queue read.
        next_read = queue.read("work", "operator", limit=1, unit="fixture")
        self.assertEqual([event["id"] for event in next_read["messages"]], [tail["id"]])

    def test_global_delivery_audit_reports_replayed_history_without_consuming(self):
        queue = self.project.kernel_queues
        self.make_item("delivery-retirement", "Store-only item", "No queue events")
        seed = row("item", ITEM_A, 1, 1)
        tail = row("transition", ITEM_A, 2, 2, status="doing", holder="role:worker")
        other = row("item", ITEM_B, 1, 3)
        for event in (seed, tail, other):
            queue.append("work", event["body"], "role:worker", id=event["id"], refs=event["refs"])
        queue.read("work", "operator", limit=1, unit="fixture")
        queue.read("work", "role:worker", cursor=seed["seq"], limit=1, unit="fixture")
        delivery = self.project.root / "queues" / "work" / "delivery"
        before = {path: path.read_bytes() for path in delivery.rglob("*.json")}
        heads = {name: queue._stored_head(name) for name in ("work",)}
        records = self.store.current_items()

        result = self.view("--global-delivery-audit")
        self.assertEqual(result.returncode, 0, result.stderr)
        rendered = json.loads(result.stdout)
        self.assertEqual(rendered["project"], "sample")
        self.assertNotIn("source_coverage_proved", rendered)
        self.assertEqual(set(rendered), {"project", "items", "global_deliveries"})
        self.assertEqual(len(rendered["items"]), 2)
        self.assertEqual([item["item"] for item in rendered["items"]],
                         sorted(item["item"] for item in rendered["items"]))
        audit = rendered["global_deliveries"]
        self.assertEqual(set(audit), {
            "actor", "authorization", "coverage", "source_coverage_proved",
            "replay_event_count", "replay_page_budget", "events", "targets",
        })
        self.assertNotIn("acknowledg", result.stdout.lower())
        self.assertEqual(audit["actor"], "operator")
        self.assertEqual(audit["authorization"], "delivery_audit")
        self.assertEqual(audit["coverage"], "replayed_history_events_only")
        self.assertIs(audit["source_coverage_proved"], False)
        self.assertEqual(audit["replay_event_count"], 3)
        self.assertEqual(audit["replay_page_budget"], 64)
        self.assertNotIn("replay_pages", audit)
        self.assertEqual(audit["events"], [
            {"item": ITEM_A, "id": seed["id"], "delivered": True},
            {"item": ITEM_A, "id": tail["id"], "delivered": False},
            {"item": ITEM_B, "id": other["id"], "delivered": False},
        ])
        self.assertEqual(len(audit["targets"]), 1)
        self.assertEqual(audit["targets"][0]["target"], "role:worker")
        self.assertEqual(audit["targets"][0]["events"], [
            {"item": ITEM_A, "id": seed["id"], "delivered": True},
            {"item": ITEM_A, "id": tail["id"], "delivered": True},
            {"item": ITEM_B, "id": other["id"], "delivered": True},
        ])
        # Bounded pages match: an explicit small bound replays the same history.
        paged = self.view("--global-delivery-audit", "--pages", "1")
        self.assertEqual(paged.returncode, 0, paged.stderr)
        self.assertEqual(json.loads(paged.stdout), rendered | {"global_deliveries": {
            **audit, "replay_page_budget": 1}})
        # Reads are non-consuming and not an atomic snapshot: rerun before acting.
        self.assertEqual({path: path.read_bytes() for path in delivery.rglob("*.json")}, before)
        self.assertEqual({name: queue._stored_head(name) for name in heads}, heads)
        self.assertEqual(self.store.current_items(), records)
        with retired_store(self.project):
            retired = self.view("--global-delivery-audit")
            retired_paged = self.view("--global-delivery-audit", "--pages", "1")
        self.assertEqual(retired.returncode, 0, retired.stderr)
        self.assertEqual(json.loads(retired.stdout), rendered)
        self.assertEqual(retired_paged.returncode, 0, retired_paged.stderr)
        retired_paged_report = json.loads(retired_paged.stdout)
        self.assertEqual(retired_paged_report, json.loads(paged.stdout))
        self.assertEqual(retired_paged_report["global_deliveries"]["replay_page_budget"], 1)
        next_read = queue.read("work", "operator", limit=1, unit="fixture")
        self.assertEqual([event["id"] for event in next_read["messages"]], [tail["id"]])

    def test_global_delivery_window_cli_skips_seal_and_reuses_thread(self):
        item = self.make_item("delivery-window", "Converted", "Private description")
        self.store.transition(item, expected_rev=1, status="doing", actor="worker", reason="Claimed")
        converted = self.convert_chain_in_process(item)
        self.assertEqual(converted.returncode, 0, converted.stderr)

        def audit(*args):
            result = capture_main(VIEW.main, ["sample", "--global-delivery-audit", *args])
            self.assertEqual(result.returncode, 0, result.stderr)
            return json.loads(result.stdout)

        with patch.dict(os.environ, MIZU_CONFIG=str(self.file)):
            full = audit()["global_deliveries"]
            with patch.object(VIEW, "_changes_replay_one", wraps=VIEW._changes_replay_one) as replay:
                window = audit("--audit-limit", "64")["global_delivery_window"]
                self.assertEqual(replay.call_count, 1)
            self.assertEqual(window["events"], full["events"])
            self.assertEqual(window["targets"], full["targets"])
            seal = audit("--audit-limit", "1")["global_delivery_window"]
            self.assertEqual(seal["events"], [])
            self.assertTrue(seal["has_more"])
            page = audit("--audit-limit", "1", "--audit-cursor", seal["next_cursor"])
            self.assertEqual(page["global_delivery_window"]["events"], full["events"][-1:])

    def test_global_delivery_window_cli_refuses_invalid_options(self):
        mode = "--global-delivery-audit"
        for args in (["--audit-limit", "1"], [mode, "--audit-cursor", "token"],
                     [mode, "--audit-limit", "1", "--summary-only"],
                     [mode, "--audit-limit", "1", "--pages", "1"],
                     [mode, "--audit-limit", "0"], [mode, "--audit-limit", "65"],
                     [mode, "--audit-limit", "1", "--audit-cursor", "invalid"]):
            with self.subTest(args=args), patch.dict(os.environ, MIZU_CONFIG=str(self.file)):
                result = capture_main(VIEW.main, ["sample", *args])
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertEqual(result.stdout, "")

    def test_global_delivery_audit_refuses_argument_conflicts(self):
        queue = self.project.kernel_queues
        seed = row("item", ITEM_A, 1, 1)
        queue.append("work", seed["body"], "role:worker", id=seed["id"])
        queue.read("work", "operator", limit=1, unit="fixture")
        for args in (["--item", ITEM_A], ["--catalog"],
                     ["--status", "open"], ["--deliveries"],
                     ["--deliveries", "--deliveries-for", "role:worker"],
                     ["--deliveries", "--delivery-audit"],
                     ["--item", ITEM_A, "--thread-audit"],
                     ["--item", ITEM_A, "--wait-results"],
                     ["--item", ITEM_A, "--object-wait-liveness"],
                     ["--open-request-result", seed["id"]]):
            with self.subTest(args=args):
                delivery = self.project.root / "queues" / "work" / "delivery"
                before = {path: path.read_bytes() for path in delivery.rglob("*.json")}
                result = self.view("--global-delivery-audit", *args)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(result.stdout, "")
                self.assertIn("cannot be combined", result.stderr)
                self.assertEqual(
                    {path: path.read_bytes() for path in delivery.rglob("*.json")}, before)

    def test_global_delivery_audit_denies_unreadable_target_without_leakage(self):
        queue = self.project.kernel_queues
        seed = row("item", ITEM_A, 1, 1)
        tail = row("transition", ITEM_A, 2, 2, status="doing", holder="role:worker")
        for event in (seed, tail):
            queue.append("work", event["body"], "role:worker", id=event["id"], refs=event["refs"])
        queue.read("work", "operator", limit=1, unit="fixture")
        delivery = self.project.root / "queues" / "work" / "delivery"
        before = {path: path.read_bytes() for path in delivery.rglob("*.json")}
        config = self.file.read_text(encoding="utf-8")
        grant = 'operator = ["role:worker"]\n'
        self.assertEqual(config.count(grant), 1)
        configured = config.replace(grant, 'operator = ["role:worker", "role:auditor"]\n', 1)
        self.file.write_text(configured, encoding="utf-8")
        try:
            read_grant = 'read = ["role:*", "operator", "host"]\n'
            self.assertIn(read_grant, configured)
            unreadable = configured.replace(
                read_grant, 'read = ["operator", "host", "role:worker"]\n', 1)
            self.file.write_text(unreadable, encoding="utf-8")
            try:
                denied = self.view("--global-delivery-audit")
                self.assertEqual(denied.returncode, 1)
                self.assertEqual(denied.stdout, "")
                self.assertIn("requires queue read access", denied.stderr)
                self.assertEqual(
                    {path: path.read_bytes() for path in delivery.rglob("*.json")}, before)
            finally:
                self.file.write_text(configured, encoding="utf-8")
            # Configured auditor is readable again: both targets are reported.
            queue.read("work", "role:auditor", limit=1, unit="fixture")
            before = {path: path.read_bytes() for path in delivery.rglob("*.json")}
            ok = self.view("--global-delivery-audit")
            self.assertEqual(ok.returncode, 0, ok.stderr)
            targets = {entry["target"] for entry in json.loads(ok.stdout)["global_deliveries"]["targets"]}
            self.assertEqual(targets, {"role:worker", "role:auditor"})
            self.assertEqual(
                {path: path.read_bytes() for path in delivery.rglob("*.json")}, before)
        finally:
            self.file.write_text(config, encoding="utf-8")

    def test_global_delivery_audit_refuses_corrupt_or_incomplete_evidence(self):
        queue = self.project.kernel_queues
        seed = row("item", ITEM_A, 1, 1)
        other = row("item", ITEM_B, 1, 2)
        for event in (seed, other):
            queue.append("work", event["body"], "role:worker", id=event["id"], refs=event["refs"])
        queue.read("work", "operator", limit=1, unit="fixture")
        delivery = self.project.root / "queues" / "work" / "delivery"
        fact, = delivery.rglob("operator.json")
        pointer = self.project.root / "queues" / "ids" / (seed["id"] + ".json")
        for path, content, error in (
            (fact, "{}", "Corrupt delivery record"),
            (pointer, None, "conflicting work delivery evidence"),
        ):
            with self.subTest(error=error):
                original = path.read_bytes()
                if content is None:
                    path.unlink()
                else:
                    path.write_text(content, encoding="utf-8")
                try:
                    result = self.view("--global-delivery-audit")
                    self.assertEqual(result.returncode, 1)
                    self.assertEqual(result.stdout, "")
                    self.assertIn(error, result.stderr)
                finally:
                    path.write_bytes(original)
        # Overflow of the bounded history refuses the whole report.
        with (patch.dict(os.environ, MIZU_CONFIG=str(self.file)),
              patch.object(VIEW, "read_global_messages",
                           side_effect=VIEW.ConversionError("work queue exceeds 1 pages"))):
            output, errors = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(output), contextlib.redirect_stderr(errors):
                self.assertEqual(VIEW.main(["sample", "--global-delivery-audit", "--pages", "1"]), 1)
            self.assertEqual(output.getvalue(), "")
            self.assertIn("work queue exceeds 1 pages", errors.getvalue())

    def test_history_views_accept_explicit_page_budgets_above_64(self):
        queue = self.project.kernel_queues
        events = (row("item", ITEM_A, 1, 1), row("item", ITEM_B, 1, 2))
        for event in events:
            queue.append("work", event["body"], "role:worker", id=event["id"], refs=event["refs"])

        detailed = self.view("--pages", "65")
        self.assertEqual(detailed.returncode, 0, detailed.stderr)
        full = json.loads(detailed.stdout)
        self.assertEqual(full["replay_page_budget"], 65)
        filtered = self.view("--pages", "65", "--status", "open")
        self.assertEqual(filtered.returncode, 0, filtered.stderr)
        filtered_report = json.loads(filtered.stdout)
        self.assertEqual(filtered_report["items"], full["items"])
        self.assertEqual(filtered_report["replay_page_budget"], 65)
        summary = self.view("--inventory-summary", "--pages", "65")
        self.assertEqual(summary.returncode, 0, summary.stderr)
        report = json.loads(summary.stdout)["inventory_summary"]
        self.assertEqual(report["replay_page_budget"], 65)
        self.assertEqual(report["item_count"], len(full["items"]))

        for args in (("--catalog", "--pages", "65"),
                     ("--global-delivery-audit", "--pages", "65")):
            with self.subTest(args=args):
                refused = self.view(*args)
                self.assertNotEqual(refused.returncode, 0)
                self.assertEqual(refused.stdout, "")
                self.assertIn("at most 64", refused.stderr)
        for value in ("0", str(sys.maxsize // VIEW.MAX_QUERY_PAGES_PER_BUDGET + 1)):
            with self.subTest(value=value):
                refused = self.view("--pages", value)
                self.assertNotEqual(refused.returncode, 0)
                self.assertEqual(refused.stdout, "")

    def test_inventory_summary_matches_detailed_status_counts_without_consuming(self):
        queue = self.project.kernel_queues
        self.make_item("inventory-retirement", "Store-only item", "No queue events")
        empty_delivery = self.project.root / "queues" / "work" / "delivery"
        empty_before = {path: path.read_bytes() for path in empty_delivery.rglob("*.json")}
        empty_head = queue._stored_head("work")
        empty_records = self.store.current_items()
        empty_detailed = self.view()
        self.assertEqual(empty_detailed.returncode, 0, empty_detailed.stderr)
        self.assertEqual(json.loads(empty_detailed.stdout)["items"], [])
        empty_result = self.view("--inventory-summary")
        self.assertEqual(empty_result.returncode, 0, empty_result.stderr)
        empty = json.loads(empty_result.stdout)["inventory_summary"]
        self.assertEqual(empty["coverage"], "replayed_work_items_only")
        self.assertIs(empty["source_coverage_proved"], False)
        self.assertEqual(empty["item_count"], 0)
        self.assertEqual(empty["status_counts"],
                         {status: 0 for status in VIEW.status_choices()})
        self.assertEqual({path: path.read_bytes() for path in empty_delivery.rglob("*.json")},
                         empty_before)
        self.assertEqual(queue._stored_head("work"), empty_head)
        self.assertEqual(self.store.current_items(), empty_records)

        events = (
            row("item", ITEM_A, 1, 1),
            row("item", ITEM_B, 1, 2),
            row("transition", ITEM_B, 2, 3, status="doing", holder="role:worker"),
        )
        for event in events:
            queue.append("work", event["body"], "role:worker", id=event["id"], refs=event["refs"])
        delivery = self.project.root / "queues" / "work" / "delivery"
        before = {path: path.read_bytes() for path in delivery.rglob("*.json")}
        head = queue._stored_head("work")
        records = self.store.current_items()

        detailed = self.view()
        self.assertEqual(detailed.returncode, 0, detailed.stderr)
        full = json.loads(detailed.stdout)
        result = self.view("--inventory-summary")
        self.assertEqual(result.returncode, 0, result.stderr)
        rendered = json.loads(result.stdout)
        self.assertEqual(set(rendered), {"project", "inventory_summary"})
        self.assertNotIn("items", rendered)
        self.assertNotIn("events", rendered)
        self.assertNotIn("acknowledg", result.stdout.lower())
        self.assertNotIn("deliver", result.stdout.lower())
        summary = rendered["inventory_summary"]
        self.assertEqual(set(summary), {"coverage", "source_coverage_proved",
                                       "replay_page_budget", "item_count", "status_counts"})
        self.assertEqual(summary["coverage"], "replayed_work_items_only")
        self.assertIs(summary["source_coverage_proved"], False)
        self.assertEqual(summary["replay_page_budget"], 64)
        expected = {status: sum(item["status"] == status for item in full["items"])
                    for status in VIEW.status_choices()}
        self.assertEqual(summary["item_count"], len(full["items"]))
        self.assertEqual(summary["status_counts"], expected)
        self.assertEqual(summary["status_counts"]["open"], 1)
        self.assertEqual(summary["status_counts"]["doing"], 1)
        self.assertEqual(summary["status_counts"]["continued"], 0)

        paged = self.view("--inventory-summary", "--pages", "1")
        self.assertEqual(paged.returncode, 0, paged.stderr)
        paged_summary = json.loads(paged.stdout)["inventory_summary"]
        self.assertEqual(paged_summary["replay_page_budget"], 1)
        self.assertEqual(paged_summary["item_count"], summary["item_count"])
        self.assertEqual(paged_summary["status_counts"], expected)
        self.assertEqual({path: path.read_bytes() for path in delivery.rglob("*.json")}, before)
        self.assertEqual(queue._stored_head("work"), head)
        self.assertEqual(self.store.current_items(), records)
        with retired_store(self.project):
            retired = self.view("--inventory-summary")
        self.assertEqual(retired.returncode, 0, retired.stderr)
        self.assertEqual(json.loads(retired.stdout), rendered)

    def test_inventory_summary_rejects_other_view_modes(self):
        item = ITEM_A
        for args in (["--item", item], ["--catalog"], ["--status", "open"],
                     ["--deliveries"], ["--global-delivery-audit"], ["--wait-results"]):
            with self.subTest(args=args):
                result = self.view("--inventory-summary", *args)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(result.stdout, "")

    def test_catalog_summary_matches_detailed_counts_without_consuming(self):
        policy = (ROOT / "examples" / "development" / "queues.toml").read_text(encoding="utf-8")
        catalog_block = policy[policy.index("[queues.work_catalog]"):policy.index("[queues.work_lineage]")]
        config_text = self.file.read_text(encoding="utf-8")
        if "[queues.work_catalog]" not in config_text:
            marker = "[queues.notices]"
            self.assertIn(marker, config_text)
            self.file.write_text(config_text.replace(marker, catalog_block + marker, 1), encoding="utf-8")
            self.config = load(self.file)
            self.project = Project(self.config, self.project.name)
            self.store = self.project.work_items
        queue = self.project.kernel_queues
        empty_names = ("work", WORK_CATALOG.QUEUE, WORK_CATALOG.ACTIVATIONS_QUEUE)
        empty_heads = {name: queue._stored_head(name) for name in empty_names}
        empty_delivery = self.project.root / "queues" / "work" / "delivery"
        empty_before = {path: path.read_bytes() for path in empty_delivery.rglob("*.json")}
        empty_records = self.store.current_items()
        empty_detailed = self.view("--catalog")
        self.assertEqual(empty_detailed.returncode, 0, empty_detailed.stderr)
        empty_full = json.loads(empty_detailed.stdout)["catalog"]
        self.assertEqual((empty_full["active"], empty_full["stale"], empty_full["incomplete"]),
                         ([], [], []))
        empty_result = self.view("--catalog-summary")
        self.assertEqual(empty_result.returncode, 0, empty_result.stderr)
        empty = json.loads(empty_result.stdout)["catalog_summary"]
        self.assertEqual(empty["catalog_scope"], "indexed_candidate_evidence_only")
        self.assertIsNone(empty["item_filter"])
        self.assertEqual((empty["active_count"], empty["stale_count"],
                          empty["incomplete_count"]), (0, 0, 0))
        self.assertEqual(empty["incomplete_reasons"], {})
        self.assertIs(empty["coverage_incomplete"], False)
        self.assertIs(empty["source_coverage_proved"], False)
        self.assertEqual({name: queue._stored_head(name) for name in empty_names}, empty_heads)
        self.assertEqual({path: path.read_bytes() for path in empty_delivery.rglob("*.json")},
                         empty_before)
        self.assertEqual(self.store.current_items(), empty_records)

        unindexed_item = self.make_item(
            "catalog-summary-unindexed-source", "Unindexed source", "No catalog candidate")
        converted = self.convert_chain_in_process(unindexed_item)
        self.assertEqual(converted.returncode, 0, converted.stderr)
        unindexed_rows = query_queue(
            queue, "work", "role:worker",
            query=item_query(unindexed_item)["query"])["rows"]
        unindexed_seed = min(unindexed_rows, key=lambda row: row["seq"])["id"]
        unindexed_record = self.store.current(unindexed_item)
        self.assertTrue(any(record["id"] == unindexed_item
                            for record in self.store.current_items()))
        unindexed_heads = {name: queue._stored_head(name) for name in empty_names}
        unindexed_before = {path: path.read_bytes()
                            for path in empty_delivery.rglob("*.json")}
        source_only_detailed = self.view("--catalog")
        self.assertEqual(source_only_detailed.returncode, 0, source_only_detailed.stderr)
        source_only_full = json.loads(source_only_detailed.stdout)["catalog"]
        self.assertEqual((source_only_full["active"], source_only_full["stale"],
                          source_only_full["incomplete"]), ([], [], []))
        source_only_result = self.view("--catalog-summary")
        self.assertEqual(source_only_result.returncode, 0, source_only_result.stderr)
        source_only = json.loads(source_only_result.stdout)["catalog_summary"]
        self.assertEqual((source_only["active_count"], source_only["stale_count"],
                          source_only["incomplete_count"]), (0, 0, 0))
        self.assertEqual(source_only["incomplete_reasons"], {})
        self.assertIs(source_only["coverage_incomplete"], False)
        self.assertIs(source_only["source_coverage_proved"], False)
        self.assertEqual({name: queue._stored_head(name) for name in empty_names},
                         unindexed_heads)
        self.assertEqual({path: path.read_bytes()
                          for path in empty_delivery.rglob("*.json")}, unindexed_before)
        self.assertEqual(self.store.current(unindexed_item), unindexed_record)

        def queue_query(request):
            return query_queue(queue, request["queue"], "role:worker",
                               query=request["query"], cursor=request.get("cursor"))

        def message_lookup(identifier):
            try:
                return queue.message(identifier, "role:worker")
            except Denied as exc:
                if exc.args == (f"No message {identifier}",):
                    return None
                raise

        source_row = row("item", ITEM_A, 1, 1, title="Indexed")
        request = {key: source_row[key] for key in ("queue", "id", "refs", "body")}
        chunks, candidate, seed = WORK_CATALOG.activation_writes(
            queue_query, request, SCHEMA, message_lookup=message_lookup)
        for write in (*chunks, candidate, seed):
            queue.append(write["queue"], write["body"], "role:worker",
                         id=write["id"], refs=write["refs"])
        closed_seed = row("item", ITEM_C, 1, 2, title="Closed")
        closed_events = (closed_seed,
                         row("transition", ITEM_C, 2, 3, title="Closed", status="dropped", reason="Closed"))
        for event in closed_events:
            queue.append("work", event["body"], "role:worker", id=event["id"], refs=event["refs"])
        closed_request = {key: closed_seed[key] for key in ("queue", "id", "refs", "body")}
        closed_chunks, closed_candidate, _ = WORK_CATALOG.activation_writes(
            queue_query, closed_request, SCHEMA, message_lookup=message_lookup)
        for write in (*closed_chunks, closed_candidate):
            queue.append(write["queue"], write["body"], "role:worker",
                         id=write["id"], refs=write["refs"])
        dangling_seed = "f" * 32
        dangling_id = WORK_CATALOG.catalog_id(ITEM_B, dangling_seed)
        queue.append(WORK_CATALOG.QUEUE,
                     {"kind": "active", "item": ITEM_B, "seed_event": dangling_seed},
                     "role:worker", id=dangling_id, refs=[])
        orphan_item = "wi_" + "d" * 32
        orphan_row = row("item", orphan_item, 1, 5, title="Orphan")
        orphan_request = {key: orphan_row[key] for key in ("queue", "id", "refs", "body")}
        orphan_chunks, _, orphan_seed = WORK_CATALOG.activation_writes(
            queue_query, orphan_request, SCHEMA, message_lookup=message_lookup)
        queue.append(orphan_seed["queue"], orphan_seed["body"], "role:worker",
                     id=orphan_seed["id"], refs=orphan_seed["refs"])
        for write in orphan_chunks:
            queue.append(write["queue"], write["body"], "role:worker",
                         id=write["id"], refs=write["refs"])
        delivery = self.project.root / "queues" / "work" / "delivery"
        before = {path: path.read_bytes() for path in delivery.rglob("*.json")}
        heads = {name: queue._stored_head(name) for name in (
            "work", WORK_CATALOG.QUEUE, WORK_CATALOG.ACTIVATIONS_QUEUE)}
        records = self.store.current_items()
        detailed = self.view("--catalog")
        self.assertEqual(detailed.returncode, 0, detailed.stderr)
        full = json.loads(detailed.stdout)["catalog"]
        result = self.view("--catalog-summary")
        self.assertEqual(result.returncode, 0, result.stderr)
        rendered = json.loads(result.stdout)
        self.assertEqual(set(rendered), {"project", "catalog_summary"})
        self.assertNotIn('"active":', result.stdout)
        summary = rendered["catalog_summary"]
        self.assertEqual(set(summary), {"catalog_scope", "item_filter",
                                       "source_coverage_proved", "page_limit",
                                       "active_count", "stale_count", "incomplete_count",
                                       "incomplete_reasons", "coverage_incomplete"})
        self.assertEqual(summary["catalog_scope"], "indexed_candidate_evidence_only")
        self.assertIsNone(summary["item_filter"])
        self.assertIs(summary["source_coverage_proved"], False)
        self.assertEqual(summary["page_limit"], 64)
        self.assertEqual(summary["active_count"], len(full["active"]))
        self.assertEqual(summary["stale_count"], len(full["stale"]))
        self.assertEqual(summary["incomplete_count"], len(full["incomplete"]))
        self.assertEqual(summary["active_count"], 1)
        self.assertEqual(summary["stale_count"], 1)
        self.assertEqual(summary["incomplete_count"], 2)
        self.assertTrue(summary["coverage_incomplete"])
        self.assertIs(summary["coverage_incomplete"], full["coverage_incomplete"])
        expected_reasons: dict[str, int] = {}
        for entry in full["incomplete"]:
            expected_reasons[entry["reason"]] = expected_reasons.get(entry["reason"], 0) + 1
        self.assertEqual(summary["incomplete_reasons"], expected_reasons)
        self.assertEqual(list(summary["incomplete_reasons"]), sorted(summary["incomplete_reasons"]))
        self.assertEqual(set(summary["incomplete_reasons"]), {"missing_work", "missing_candidate"})
        self.assertIn("missing_work", result.stdout)
        self.assertNotIn("acknowledg", result.stdout.lower())
        selected = self.view("--catalog-summary", "--item", ITEM_A)
        self.assertEqual(selected.returncode, 0, selected.stderr)
        targeted = json.loads(selected.stdout)["catalog_summary"]
        self.assertEqual(targeted["catalog_scope"], "indexed_item_candidate_evidence_only")
        self.assertEqual(targeted["item_filter"], ITEM_A)
        self.assertIs(targeted["source_coverage_proved"], False)
        self.assertEqual(targeted["active_count"], 1)
        self.assertEqual(targeted["incomplete_count"], 0)
        self.assertEqual(targeted["incomplete_reasons"], {})
        self.assertIs(targeted["coverage_incomplete"], False)

        missing = self.view("--catalog-summary", "--item", ITEM_B)
        self.assertEqual(missing.returncode, 0, missing.stderr)
        absent = json.loads(missing.stdout)["catalog_summary"]
        self.assertEqual(absent["item_filter"], ITEM_B)
        self.assertEqual(absent["active_count"], 0)
        self.assertEqual(absent["incomplete_count"], 1)
        self.assertEqual(absent["incomplete_reasons"], {"missing_work": 1})
        self.assertIs(absent["coverage_incomplete"], True)

        paged = self.view("--catalog-summary", "--pages", "1")
        self.assertEqual(paged.returncode, 0, paged.stderr)
        paged_summary = json.loads(paged.stdout)["catalog_summary"]
        self.assertEqual(paged_summary["page_limit"], 1)
        self.assertEqual({k: paged_summary[k] for k in (
            "active_count", "stale_count", "incomplete_count",
            "incomplete_reasons", "coverage_incomplete")},
            {k: summary[k] for k in (
                "active_count", "stale_count", "incomplete_count",
                "incomplete_reasons", "coverage_incomplete")})
        self.assertEqual({path: path.read_bytes() for path in delivery.rglob("*.json")}, before)
        self.assertEqual({name: queue._stored_head(name) for name in heads}, heads)
        self.assertEqual(self.store.current_items(), records)
        with retired_store(self.project):
            retired_detailed = self.view("--catalog")
            retired_summary = self.view("--catalog-summary")
        self.assertEqual((retired_detailed.returncode, retired_summary.returncode), (0, 0),
                         retired_detailed.stderr + retired_summary.stderr)
        self.assertEqual(retired_detailed.stdout, detailed.stdout)
        self.assertEqual(retired_summary.stdout, result.stdout)
        next_read = queue.read("work", "operator", limit=1, unit="fixture")
        self.assertEqual([event["id"] for event in next_read["messages"]],
                         [unindexed_seed])

    def test_catalog_summary_refuses_argument_conflicts_and_page_bounds(self):
        queue = self.project.kernel_queues
        head = queue._stored_head("work")
        delivery = self.project.root / "queues" / "work" / "delivery"
        before = {path: path.read_bytes() for path in delivery.rglob("*.json")}
        for args in (["--catalog"], ["--status", "open"],
                     ["--item", ITEM_A, "--deliveries"],
                     ["--global-delivery-audit"], ["--inventory-summary"],
                     ["--item", ITEM_A, "--thread-audit"],
                     ["--item", ITEM_A, "--wait-results"],
                     ["--open-request-result", "1" * 32]):
            with self.subTest(args=args):
                result = self.view("--catalog-summary", *args)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(result.stdout, "")
                self.assertIn("cannot be combined", result.stderr)
        for args in (["--catalog-summary", "--pages", "65"],
                     ["--catalog-summary", "--pages", "0"],
                     ["--catalog-summary", "--item", ITEM_A, "--pages", "65"]):
            with self.subTest(args=args):
                refused = self.view(*args)
                self.assertNotEqual(refused.returncode, 0)
                self.assertEqual(refused.stdout, "")
        refused = self.view("--catalog", "--catalog-summary")
        self.assertNotEqual(refused.returncode, 0)
        self.assertEqual(refused.stdout, "")
        self.assertIn("cannot be combined", refused.stderr)
        for mode in ("--catalog", "--catalog-summary"):
            with self.subTest(repeated_item_mode=mode):
                repeated = self.view(mode, "--item", ITEM_A, "--item", ITEM_B)
                self.assertEqual(repeated.returncode, 1)
                self.assertEqual(repeated.stdout, "")
                self.assertIn(f"{mode} accepts only one --item", repeated.stderr)
        self.assertEqual(queue._stored_head("work"), head)
        self.assertEqual({path: path.read_bytes() for path in delivery.rglob("*.json")}, before)

    def test_exact_item_views_reject_repeated_selectors_without_side_effects(self):
        queue = self.project.kernel_queues
        head = queue._stored_head("work")
        delivery = self.project.root / "queues" / "work" / "delivery"
        before = {path: path.read_bytes() for path in delivery.rglob("*.json")}
        options = (
            ("--object-wait-liveness",),
            ("--outside-fact-resolution-plan",),
            ("--code-change-resolution-plan", "--current-snapshot", "a" * 64),
            ("--deliveries", "--delivery-audit"),
        )
        for mode_options in options:
            with self.subTest(options=mode_options):
                result = self.view("--item", ITEM_A, *mode_options,
                                   "--item", ITEM_B)
                self.assertEqual(result.returncode, 1)
                self.assertEqual(result.stdout, "")
                self.assertIn("accepts only one --item", result.stderr)
        self.assertEqual(queue._stored_head("work"), head)
        self.assertEqual({path: path.read_bytes() for path in delivery.rglob("*.json")}, before)

    def test_repeated_exact_value_selectors_refuse_before_process_access(self):
        queue = self.project.kernel_queues
        head = queue._stored_head("work")
        delivery = self.project.root / "queues" / "work" / "delivery"
        before = {path: path.read_bytes() for path in delivery.rglob("*.json")}
        result = self.view("--item", ITEM_A, "--deliveries",
                           "--deliveries-for=role:worker", "--deliveries-f=role:operator")
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stdout, "")
        self.assertIn("--deliveries-for may only be specified once", result.stderr)
        self.assertEqual(queue._stored_head("work"), head)
        self.assertEqual({path: path.read_bytes() for path in delivery.rglob("*.json")}, before)

    def test_abbreviated_exact_item_view_rejects_repeats_before_process_access(self):
        queue = self.project.kernel_queues
        head = queue._stored_head("work")
        result = self.view("--catalog-s", "--ite", ITEM_A, "--ite", ITEM_B)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stdout, "")
        self.assertIn("--catalog-summary accepts only one --item", result.stderr)
        self.assertEqual(queue._stored_head("work"), head)

    def test_global_delivery_summary_matches_detailed_counts_without_consuming(self):
        config = self.file.read_text(encoding="utf-8")
        grant = 'operator = ["role:worker"]\n'
        self.assertEqual(config.count(grant), 1)
        configured = config.replace(grant, 'operator = ["role:auditor", "role:worker"]\n', 1)
        self.file.write_text(configured, encoding="utf-8")
        self.config = load(self.file)
        self.project = Project(self.config, self.project.name)
        self.store = self.project.work_items
        queue = self.project.kernel_queues
        empty_delivery = self.project.root / "queues" / "work" / "delivery"
        empty_before = {path: path.read_bytes() for path in empty_delivery.rglob("*.json")}
        empty_head = queue._stored_head("work")
        empty_records = self.store.current_items()
        empty_detailed = self.view("--global-delivery-audit")
        self.assertEqual(empty_detailed.returncode, 0, empty_detailed.stderr)
        empty_full = json.loads(empty_detailed.stdout)["global_deliveries"]
        self.assertEqual(empty_full["events"], [])
        self.assertEqual(empty_full["targets"], [
            {"target": "role:auditor", "events": []},
            {"target": "role:worker", "events": []},
        ])
        empty_result = self.view("--global-delivery-audit", "--summary-only")
        self.assertEqual(empty_result.returncode, 0, empty_result.stderr)
        empty = json.loads(empty_result.stdout)["global_delivery_summary"]
        self.assertEqual(empty["replay_event_count"], 0)
        self.assertEqual((empty["delivered_count"], empty["not_delivered_count"]), (0, 0))
        self.assertEqual(empty["targets"], [
            {"target": "role:auditor", "delivered_count": 0, "not_delivered_count": 0},
            {"target": "role:worker", "delivered_count": 0, "not_delivered_count": 0},
        ])
        self.assertIs(empty["source_coverage_proved"], False)
        self.assertNotIn("acknowledg", empty_result.stdout.lower())
        self.assertEqual({path: path.read_bytes() for path in empty_delivery.rglob("*.json")},
                         empty_before)
        self.assertEqual(queue._stored_head("work"), empty_head)
        self.assertEqual(self.store.current_items(), empty_records)
        seed = row("item", ITEM_A, 1, 1)
        tail = row("transition", ITEM_A, 2, 2, status="doing", holder="role:worker")
        other = row("item", ITEM_B, 1, 3)
        for event in (seed, tail, other):
            queue.append("work", event["body"], "role:worker", id=event["id"], refs=event["refs"])
        queue.read("work", "operator", limit=1, unit="fixture")
        queue.read("work", "role:auditor", limit=1, unit="fixture")
        queue.read("work", "role:worker", cursor=seed["seq"], limit=1, unit="fixture")
        delivery = self.project.root / "queues" / "work" / "delivery"
        before = {path: path.read_bytes() for path in delivery.rglob("*.json")}
        heads = {"work": queue._stored_head("work")}
        records = self.store.current_items()

        detailed = self.view("--global-delivery-audit")
        self.assertEqual(detailed.returncode, 0, detailed.stderr)
        full = json.loads(detailed.stdout)
        self.assertEqual(set(full), {"project", "items", "global_deliveries"})
        result = self.view("--global-delivery-audit", "--summary-only")
        self.assertEqual(result.returncode, 0, result.stderr)
        rendered = json.loads(result.stdout)
        self.assertEqual(set(rendered), {"project", "global_delivery_summary"})
        summary = rendered["global_delivery_summary"]
        self.assertEqual(summary["actor"], "operator")
        self.assertEqual(summary["authorization"], "delivery_audit")
        self.assertEqual(summary["coverage"], "replayed_history_events_only")
        self.assertIs(summary["source_coverage_proved"], False)
        self.assertEqual(summary["replay_page_budget"], 64)
        self.assertEqual(summary["replay_event_count"], 3)
        self.assertEqual(summary["replay_event_count"],
                         full["global_deliveries"]["replay_event_count"])
        self.assertNotIn("items", rendered)
        self.assertNotIn("events", summary)
        self.assertNotIn("acknowledg", result.stdout.lower())

        def counts(events):
            delivered = sum(entry["delivered"] for entry in events)
            return {"delivered_count": delivered,
                    "not_delivered_count": len(events) - delivered}

        self.assertEqual({key: summary[key] for key in counts(full["global_deliveries"]["events"])},
                         counts(full["global_deliveries"]["events"]))
        self.assertEqual(summary["targets"], [
            {"target": target["target"], **counts(target["events"])}
            for target in full["global_deliveries"]["targets"]])
        self.assertEqual([event["delivered"] for event in full["global_deliveries"]["events"]],
                         [True, False, False])
        self.assertEqual([event["delivered"] for event in
                          full["global_deliveries"]["targets"][0]["events"]],
                         [True, False, False])
        self.assertEqual([event["delivered"] for event in
                          full["global_deliveries"]["targets"][1]["events"]],
                         [True, True, True])
        self.assertEqual(summary["targets"], [
            {"target": "role:auditor", "delivered_count": 1,
             "not_delivered_count": 2},
            {"target": "role:worker", "delivered_count": 3,
             "not_delivered_count": 0},
        ])

        paged = self.view("--global-delivery-audit", "--summary-only", "--pages", "1")
        self.assertEqual(paged.returncode, 0, paged.stderr)
        paged_summary = json.loads(paged.stdout)["global_delivery_summary"]
        self.assertEqual(paged_summary["replay_page_budget"], 1)
        self.assertEqual({key: value for key, value in paged_summary.items()
                          if key != "replay_page_budget"},
                         {key: value for key, value in summary.items()
                          if key != "replay_page_budget"})

        stanza = ('[queues.work.delivery_audit] # operator may inspect worker delivery facts, read-only\n'
                  'operator = ["role:auditor", "role:worker"]\n')
        self.assertEqual(configured.count(stanza), 1)
        self.file.write_text(configured.replace(stanza, "", 1), encoding="utf-8")
        self.config = load(self.file)
        self.project = Project(self.config, self.project.name)
        self.store = self.project.work_items
        queue = self.project.kernel_queues
        empty_result = self.view("--global-delivery-audit", "--summary-only")
        self.assertEqual(empty_result.returncode, 0, empty_result.stderr)
        empty = json.loads(empty_result.stdout)["global_delivery_summary"]
        self.assertEqual(empty["targets"], [])
        self.assertEqual((empty["delivered_count"], empty["not_delivered_count"]), (1, 2))
        self.assertIs(empty["source_coverage_proved"], False)
        self.assertNotIn("acknowledg", empty_result.stdout.lower())

        self.assertEqual({path: path.read_bytes() for path in delivery.rglob("*.json")}, before)
        self.assertEqual(queue._stored_head("work"), heads["work"])
        self.assertEqual(self.store.current_items(), records)
        next_read = queue.read("work", "operator", limit=1, unit="fixture")
        self.assertEqual([event["id"] for event in next_read["messages"]], [tail["id"]])

    def test_global_delivery_summary_rejects_without_global_audit(self):
        for args in (["--summary-only"],
                     ["--summary-only", "--item", ITEM_A],
                     ["--summary-only", "--pages", "1"]):
            with self.subTest(args=args):
                result = self.view(*args)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(result.stdout, "")
                self.assertIn("--summary-only", result.stderr)
                self.assertIn("--global-delivery-audit", result.stderr)
        conflict = self.view("--global-delivery-audit", "--summary-only", "--item", ITEM_A)
        self.assertNotEqual(conflict.returncode, 0)
        self.assertEqual(conflict.stdout, "")
        self.assertIn("cannot be combined", conflict.stderr)

    def test_global_deliveries_scale_linearly_beyond_4096_rows_without_consuming(self):
        # Real QueueStore + real query_queue regression beyond 4096 rows: one
        # short one-event item per seq keeps metadata responses below the byte
        # cap; the page bound is set by examined rows.
        queue = self.project.kernel_queues
        total = 4097
        # The query test needs immutable real queue rows, not 4,097 individually
        # durable appends; seed the exact message/index shape in one fixture step.
        seed_messages(
            self.project.root, "work", 1, total, author="role:worker",
            body=lambda seq: {"kind": "item", "item": f"wi_{seq - 1:032x}",
                              "rev": 1, "title": "T", "status": "open"})
        delivery_root = self.project.root / "queues" / "work" / "delivery"
        before_heads = {name: queue._stored_head(name) for name in ("work",)}
        # Credit one endpoint so both relation partitions contain real evidence.
        credited = queue.read("work", "operator", cursor=total - 1,
                              limit=1, unit="fixture")
        self.assertEqual([row["seq"] for row in credited["messages"]], [total])
        before_files = ({path: path.read_bytes() for path in delivery_root.rglob("*.json")}
                        if delivery_root.exists() else {})
        before_operator = [queue.delivered("work", seq, "operator") for seq in (1, total)]
        self.assertEqual(before_operator, [False, True])

        def plain_query(args):
            return query_queue(queue, args["queue"], "operator",
                               query=args["query"], cursor=args.get("cursor"))

        messages = VIEW.read_global_messages(plain_query, 64)
        self.assertEqual(len(messages), total)
        views, _state_events, selected_events, _selected_seals = VIEW._replay(
            messages, SCHEMA, snapshot_lookup=lambda key: (_ for _ in ()).throw(
                AssertionError("no snapshot expected")), message_lookup=lambda key: (_ for _ in ()).throw(
                AssertionError("no message expected")), include_selected_events=True)
        self.assertEqual(len(views), total)
        history = VIEW._checked_history_map(messages)
        replay = VIEW._checked_global_event_map(selected_events)
        self.assertEqual(len(history), total)
        self.assertEqual(len(replay), total)
        page_bound = (2 * total + VIEW.MAX_ROWS - 1) // VIEW.MAX_ROWS
        # Old chunked code batched 64 seqs with a seq-IN filter and no scope,
        # forcing one full history scan per 64-seq chunk (65 chunks here) under
        # the default 64-page bound, which fails beyond 4096 rows. The fixed
        # code runs one complete scan per partition and principal.
        self.assertGreater(total, VIEW.MAX_PAGES * VIEW.MAX_ROWS)

        calls: list[tuple[str, str]] = []

        def counting_query(args):
            query = args["query"]
            self.assertNotIn("scope", query)
            # No per-chunk seq predicate: the global scan has no IN filter.
            self.assertNotIn("values", str(query.get("where", {})))
            where = query["where"]
            self.assertIn(where.get("op"), ("exists", "not_exists"))
            self.assertEqual(where.get("relation"), "deliveries")
            calls.append((where["op"], where["where"]["value"]))
            return plain_query(args)

        report = VIEW._global_deliveries(
            counting_query, messages, selected_events, actor="operator",
            own_delivery=lambda seq: queue.delivered("work", seq, "operator"))
        self.assertEqual(report["replay_event_count"], total)
        self.assertEqual([event["delivered"] for event in report["events"]],
                         [seq == total for seq in range(1, total + 1)])
        self.assertEqual(report["targets"], [])
        # Linear: one scan per partition for this principal, each bounded by
        # ceil(2*N/64). No full scan per 64-seq chunk.
        self.assertEqual(len(set(calls)), 2)
        for op in ("exists", "not_exists"):
            self.assertIn((op, "operator"), calls)
            # Both query partitions advance over more than the old 64-page cap.
            self.assertGreater(calls.count((op, "operator")), VIEW.MAX_PAGES)
        self.assertLessEqual(len(calls), 2 * page_bound)
        # No delivery facts or queue state changed: reads are non-consuming.
        after_files = ({path: path.read_bytes() for path in delivery_root.rglob("*.json")}
                       if delivery_root.exists() else {})
        self.assertEqual(after_files, before_files)
        self.assertEqual({name: queue._stored_head(name) for name in ("work",)},
                         before_heads)
        self.assertEqual([queue.delivered("work", seq, "operator") for seq in (1, total)],
                         before_operator)

    def test_thread_audit_is_metadata_only_and_does_not_record_delivery(self):
        item = self.make_item("thread-audit", "Audited item", "Private event description")
        self.store.transition(item, expected_rev=1, status="doing", actor="worker",
                              reason="Claimed")
        converted = self.convert_chain_in_process(item)
        self.assertEqual(converted.returncode, 0, converted.stderr)
        queue = self.project.kernel_queues
        queue_head = queue._stored_head("work")

        observed = self.view("--item", item, "--thread-audit")
        self.assertEqual(queue._stored_head("work"), queue_head)
        self.assertEqual(observed.returncode, 0, observed.stderr)
        report = json.loads(observed.stdout)["thread_audit"]
        self.assertEqual(report["item"], item)
        self.assertEqual(report["coverage"], "selected_thread_only")
        self.assertIs(report["source_coverage_proved"], False)
        self.assertTrue(report["thread_found"])
        self.assertEqual(report["current"], {"rev": 2, "status": "doing"})
        self.assertEqual(report["event_count"], len(report["events"]))
        self.assertGreater(report["event_count"], 0)
        self.assertIsNotNone(report["seal_event"])
        self.assertTrue(all(set(event) == {"id", "seq", "refs", "kind", "rev", "status"}
                            for event in report["events"]))
        self.assertNotIn("Private event description", observed.stdout)
        for event in report["events"]:
            self.assertFalse(queue.delivered("work", event["seq"], "operator"))
        seal = queue.message(report["seal_event"], "operator")
        self.assertFalse(queue.delivered("work", seal["seq"], "operator"))

        missing = self.make_item("thread-audit-missing", "Not indexed", "Description")
        absent = self.view("--item", missing, "--thread-audit")
        self.assertEqual(absent.returncode, 0, absent.stderr)
        absent_report = json.loads(absent.stdout)["thread_audit"]
        self.assertEqual(absent_report["coverage"], "selected_thread_only")
        self.assertIs(absent_report["source_coverage_proved"], False)
        self.assertFalse(absent_report["thread_found"])
        self.assertEqual(absent_report["current"], None)
        self.assertEqual(absent_report["event_count"], 0)
        self.assertEqual(absent_report["events"], [])
        self.assertIsNone(absent_report["seal_event"])

        without_item = self.view("--thread-audit")
        self.assertEqual(without_item.returncode, 1)
        self.assertIn("requires --item", without_item.stderr)
        conflict = self.view("--item", item, "--thread-audit", "--deliveries")
        self.assertEqual(conflict.returncode, 1)
        self.assertIn("cannot be combined", conflict.stderr)

    def test_wait_results_reports_live_receipt_and_refuses_removed_receipt(self):
        queue = self.wait_results_queue()
        self.make_item("wait-results-retirement", "Store-only item", "No queue events")

        wait = {"kind": "ci"}
        events = [
            row("item", ITEM_A, 1, 1, author="role:worker"),
            row("transition", ITEM_A, 2, 2, author="role:worker",
                status="blocked", holder="role:worker"),
            row("wait", ITEM_A, 2, 3, author="role:worker", status="blocked",
                body=json.dumps(wait)),
        ]
        stored = []
        for event in events:
            stored.append(queue.append(
                "work", event["body"], "role:worker", id=event["id"],
                refs=event["refs"], now=event_time(event["seq"])))
        seed, transition, wait_event = stored
        result = queue.append(
            RESULTS, actor="host",
            **build_result("ci", wait_event, holder="role:worker",
                           observed_at=event_time(4), detail={"seen": True}))
        receipt = MessageAckSource(
            RESULTS, result["id"],
            hashlib.sha256(canonical(result["body"])).hexdigest(),
            hashlib.sha256(canonical(result["refs"])).hexdigest(), ACK_QUEUE)
        token = receipt.token("worker")
        self.assertTrue(receipt.append(queue, "worker", token))

        queues = ("work", RESULTS, ACK_QUEUE)
        heads_before = {name: queue._stored_head(name) for name in queues}
        delivered_before = {
            (name, seq, principal): queue.delivered(name, seq, principal)
            for name, head in heads_before.items() for seq in range(1, head + 1)
            for principal in ("operator", "role:worker", "host")
            if not (name == ACK_QUEUE and principal == "role:worker")}
        store_before = self.seed_fingerprint()

        output = self.view("--item", ITEM_A, "--wait-results")

        self.assertEqual(output.returncode, 0, output.stderr)
        self.assertEqual(output.stderr, "")
        report = json.loads(output.stdout)
        self.assertEqual(report["project"], "sample")
        waits = report["wait_results"]
        self.assertEqual(waits["wait_event"], wait_event["id"])
        self.assertEqual(waits["coverage"], "exact_current_wait_event_only")
        self.assertEqual(waits["candidates"], [{
            "id": result["id"], "kind": "ci", "observed_at": event_time(4),
            "source_digest": result["body"]["source_digest"],
            "detail": {"seen": True},
            "acknowledgement": {"status": "live_receipt", "receipt": token[:32],
                                 "principal": "role:worker"},
        }])
        self.assertTrue(waits["acknowledgement_proved"])
        self.assertFalse(waits["source_truth_proved"])
        self.assertFalse(waits["delivery_proved"])
        self.assertFalse(waits["resolution_proved"])
        self.assertFalse(waits["historical_coverage_proved"])
        self.assertEqual({name: queue._stored_head(name) for name in queues}, heads_before)

        def delivery_facts():
            return {
                (name, seq, principal): queue.delivered(name, seq, principal)
                for name, head in heads_before.items() for seq in range(1, head + 1)
                for principal in ("operator", "role:worker", "host")
                if not (name == ACK_QUEUE and principal == "role:worker")}

        self.assertEqual(delivery_facts(), delivered_before)
        scopes = {
            "work": {"field": "body.item", "value": ITEM_A},
            RESULTS: {"field": "body.wait_event", "value": wait_event["id"]},
            ACK_QUEUE: {"field": "body.source_id", "value": result["id"]},
        }
        expected_ids = {
            "work": {seed["id"], transition["id"], wait_event["id"]},
            RESULTS: {result["id"]}, ACK_QUEUE: {token[:32]},
        }
        for name in queues:
            page = query_queue(queue, name, "operator", query={
                "scope": scopes[name], "select": ["id", "removed"], "limit": 8})
            self.assertIsNone(page["next"])
            self.assertFalse(page["more"])
            self.assertEqual({row["id"] for row in page["rows"]}, expected_ids[name])
            self.assertTrue(all(row["removed"] is False for row in page["rows"]))
        self.assertEqual(delivery_facts(), delivered_before)
        self.assertEqual(self.seed_fingerprint(), store_before)
        with retired_store(self.project):
            retired = self.view("--item", ITEM_A, "--wait-results")
        self.assertEqual(retired.returncode, 0, retired.stderr)
        self.assertEqual(json.loads(retired.stdout), report)

        queue.remove(token[:32], "operator")
        heads_after_removal = {name: queue._stored_head(name) for name in queues}
        deliveries_after_removal = delivery_facts()
        refused = self.view("--item", ITEM_A, "--wait-results")
        self.assertEqual(refused.returncode, 1)
        self.assertEqual(refused.stdout, "")
        self.assertIn("removed wait result acknowledgement", refused.stderr)
        self.assertEqual({name: queue._stored_head(name) for name in queues},
                         heads_after_removal)
        self.assertEqual(delivery_facts(), deliveries_after_removal)

    def test_wait_results_reports_proposal_merge_without_claiming_resolution(self):
        queue = self.wait_results_queue()

        wait = {"kind": "proposal_merged", "publication_id": "a" * 64,
                "proposal_id": "forge:owner/repo#1",
                "head": {"repo": "owner/repo", "ref": "refs/heads/feature", "sha": "b" * 40},
                "base": {"repo": "owner/repo", "ref": "main", "sha": "c" * 40}}
        events = [
            row("item", ITEM_A, 1, 1, author="role:worker"),
            row("transition", ITEM_A, 2, 2, author="role:worker",
                status="blocked", holder="role:worker"),
            row("wait", ITEM_A, 2, 3, author="role:worker", status="blocked",
                body=canonical(wait).decode("utf-8")),
        ]
        stored = [queue.append("work", event["body"], "role:worker", id=event["id"],
                               refs=event["refs"], now=event_time(event["seq"]))
                  for event in events]
        detail = {"kind": "proposal_merged", "trust": "external-untrusted",
                  "state": "merged", "wait": wait}
        result = queue.append(RESULTS, actor="host", **build_result(
            "proposal_merged", stored[-1], holder="role:worker",
            observed_at=event_time(4), detail=detail))
        queues = ("work", RESULTS, ACK_QUEUE)
        heads_before = {name: queue._stored_head(name) for name in queues}

        def delivery_facts():
            return {
                (name, seq, principal): queue.delivered(name, seq, principal)
                for name, head in heads_before.items() for seq in range(1, head + 1)
                for principal in ("operator", "role:worker", "host")
                if not (name == ACK_QUEUE and principal == "role:worker")
            }

        delivered_before = delivery_facts()
        store_before = self.seed_fingerprint()
        output = self.view("--item", ITEM_A, "--wait-results")
        self.assertEqual(output.returncode, 0, output.stderr)
        self.assertEqual(output.stderr, "")
        report = json.loads(output.stdout)["wait_results"]
        self.assertEqual(report["wait_event"], stored[-1]["id"])
        self.assertEqual(report["wait_kind"], "proposal_merged")
        self.assertEqual(report["coverage"], "exact_current_wait_event_only")
        self.assertEqual(report["candidates"], [{
            "id": result["id"], "kind": "proposal_merged", "observed_at": event_time(4),
            "source_digest": result["body"]["source_digest"], "detail": detail,
            "acknowledgement": {"status": "no_live_receipt_observed"},
        }])
        for field in ("source_truth_proved", "delivery_proved", "resolution_proved",
                      "historical_coverage_proved", "acknowledgement_proved"):
            self.assertIs(report[field], False)
        self.assertEqual({name: queue._stored_head(name) for name in queues}, heads_before)
        self.assertEqual(delivery_facts(), delivered_before)
        self.assertEqual(self.seed_fingerprint(), store_before)

    def test_wait_results_lists_publication_notice_and_ci_candidates(self):
        queue = self.wait_results_queue()
        wait = {"kind": "publication_ci", "snapshot_id": "a" * 64,
                "code_digest": "b" * 64, "checks": ["build"]}
        events = [
            row("item", ITEM_A, 1, 1, author="role:worker"),
            row("transition", ITEM_A, 2, 2, author="role:worker",
                status="blocked", holder="role:worker"),
            row("wait", ITEM_A, 2, 3, author="role:worker", status="blocked",
                body=canonical(wait).decode("utf-8")),
        ]
        stored = [queue.append("work", event["body"], "role:worker", id=event["id"],
                               refs=event["refs"], now=event_time(event["seq"]))
                  for event in events]
        notice = queue.append(RESULTS, actor="host", **build_result(
            "publication_recorded", stored[-1], holder="role:worker",
            observed_at=event_time(4), detail={"source": "publication"}))
        ci = queue.append(RESULTS, actor="host", **build_result(
            "ci", stored[-1], holder="role:worker",
            observed_at=event_time(5), detail={"source": "ci"}))
        queues = ("work", RESULTS, ACK_QUEUE)
        heads_before = {name: queue._stored_head(name) for name in queues}

        def delivery_facts():
            return {
                (name, seq, principal): queue.delivered(name, seq, principal)
                for name, head in heads_before.items() for seq in range(1, head + 1)
                for principal in ("operator", "role:worker", "host")
                if not (name == ACK_QUEUE and principal == "role:worker")
            }

        delivered_before = delivery_facts()
        store_before = self.seed_fingerprint()
        output = self.view("--item", ITEM_A, "--wait-results")
        self.assertEqual(output.returncode, 0, output.stderr)
        self.assertEqual(output.stderr, "")
        report = json.loads(output.stdout)["wait_results"]
        self.assertEqual(report["wait_event"], stored[-1]["id"])
        self.assertEqual(report["wait_kind"], "publication_ci")
        self.assertEqual(report["holder"], "role:worker")
        self.assertEqual(report["coverage"], "exact_current_wait_event_only")
        self.assertEqual(report["candidates"], [
            {"id": ci["id"], "kind": "ci", "observed_at": event_time(5),
             "source_digest": ci["body"]["source_digest"], "detail": {"source": "ci"},
             "acknowledgement": {"status": "no_live_receipt_observed"}},
            {"id": notice["id"], "kind": "publication_recorded", "observed_at": event_time(4),
             "source_digest": notice["body"]["source_digest"],
             "detail": {"source": "publication"},
             "acknowledgement": {"status": "no_live_receipt_observed"}},
        ])
        for field in ("source_truth_proved", "delivery_proved", "resolution_proved",
                      "historical_coverage_proved", "acknowledgement_proved"):
            self.assertIs(report[field], False)
        self.assertEqual({name: queue._stored_head(name) for name in queues}, heads_before)
        self.assertEqual(delivery_facts(), delivered_before)
        self.assertEqual(self.seed_fingerprint(), store_before)

    def test_wait_results_distinguishes_missing_and_refuses_malformed_receipts(self):
        queue = self.wait_results_queue()

        def add_waiter(item_id, first_seq, *, with_result, status="blocked"):
            events = [
                row("item", item_id, 1, first_seq, author="role:worker"),
                row("transition", item_id, 2, first_seq + 1, author="role:worker",
                    status=status, holder="role:worker"),
                row("wait", item_id, 2, first_seq + 2, author="role:worker",
                    status=status, body=json.dumps({"kind": "ci"})),
            ]
            stored = [queue.append(
                "work", event["body"], "role:worker", id=event["id"],
                refs=event["refs"], now=event_time(event["seq"])) for event in events]
            if not with_result:
                return stored[-1], None
            result = queue.append(
                RESULTS, actor="host",
                **build_result("ci", stored[-1], holder="role:worker",
                               observed_at=event_time(first_seq + 3), detail={"seen": True}))
            return stored[-1], result

        no_receipt_wait, result = add_waiter(ITEM_B, 1, with_result=True)
        empty_wait, _ = add_waiter(ITEM_C, 4, with_result=False)
        malformed_wait, malformed_result = add_waiter(ITEM_A, 7, with_result=True)
        doing_item = "wi_" + "d" * 32
        doing_wait, _ = add_waiter(doing_item, 10, with_result=False, status="doing")
        actual_digest = hashlib.sha256(canonical(malformed_result["body"])).hexdigest()
        wrong_digest = "f" * 64 if actual_digest != "f" * 64 else "e" * 64
        refs_digest = hashlib.sha256(canonical(malformed_result["refs"])).hexdigest()
        malformed_source = MessageAckSource(
            RESULTS, malformed_result["id"], wrong_digest, refs_digest, ACK_QUEUE)
        malformed_token = malformed_source.token("worker")
        queue.append(ACK_QUEUE,
                     {"source_queue": RESULTS, "source_id": malformed_result["id"],
                      "source_digest": wrong_digest, "source_refs_digest": refs_digest,
                      "ack_token": malformed_token, "principal": "role:worker"},
                     "host", id=malformed_token[:32], refs=[malformed_result["id"]])
        queues = ("work", RESULTS, ACK_QUEUE)
        heads_before = {name: queue._stored_head(name) for name in queues}

        def delivery_facts():
            return {
                (name, seq, principal): queue.delivered(name, seq, principal)
                for name, head in heads_before.items() for seq in range(1, head + 1)
                for principal in ("operator", "role:worker", "host")
                if not (name == ACK_QUEUE and principal == "role:worker")
            }

        delivered_before = delivery_facts()
        store_before = self.seed_fingerprint()
        no_receipt_output = self.view("--item", ITEM_B, "--wait-results")
        empty_output = self.view("--item", ITEM_C, "--wait-results")
        malformed_output = self.view("--item", ITEM_A, "--wait-results")
        doing_output = self.view("--item", doing_item, "--wait-results")
        self.assertEqual(no_receipt_output.returncode, 0, no_receipt_output.stderr)
        self.assertEqual(empty_output.returncode, 0, empty_output.stderr)
        self.assertEqual(doing_output.returncode, 0, doing_output.stderr)
        self.assertEqual(malformed_output.returncode, 1)
        self.assertEqual(malformed_output.stdout, "")
        self.assertIn("wait result acknowledgement digest does not match the exact result",
                      malformed_output.stderr)
        no_receipt = json.loads(no_receipt_output.stdout)["wait_results"]
        empty = json.loads(empty_output.stdout)["wait_results"]
        doing = json.loads(doing_output.stdout)["wait_results"]

        def assert_conservative(report):
            self.assertEqual(report["coverage"], "exact_current_wait_event_only")
            for field in ("source_truth_proved", "delivery_proved", "resolution_proved",
                          "historical_coverage_proved", "acknowledgement_proved"):
                self.assertIs(report[field], False)

        self.assertEqual(no_receipt["wait_event"], no_receipt_wait["id"])
        self.assertEqual(no_receipt["candidates"], [{
            "id": result["id"], "kind": "ci", "observed_at": event_time(4),
            "source_digest": result["body"]["source_digest"], "detail": {"seen": True},
            "acknowledgement": {"status": "no_live_receipt_observed"},
        }])
        assert_conservative(no_receipt)
        self.assertEqual(empty["wait_event"], empty_wait["id"])
        self.assertEqual(empty["candidates"], [])
        assert_conservative(empty)
        self.assertEqual(doing["wait_event"], doing_wait["id"])
        self.assertEqual(doing["wait_kind"], "ci")
        self.assertEqual(doing["holder"], "role:worker")
        self.assertEqual(doing["candidates"], [])
        assert_conservative(doing)
        self.assertEqual(malformed_wait["id"], malformed_result["body"]["wait_event"])
        self.assertEqual({name: queue._stored_head(name) for name in queues}, heads_before)
        self.assertEqual(delivery_facts(), delivered_before)
        self.assertEqual(self.seed_fingerprint(), store_before)

    def test_open_request_result_refuses_undeclared_or_unreadable_queues(self):
        for args in (("--open-request-result", "a" * 32),
                     ("--item", ITEM_A, "--open-requests")):
            with self.subTest(args=args):
                result = self.view(*args)
                self.assertEqual(result.returncode, 1)
                self.assertEqual(result.stdout, "")
                self.assertIn("queue read access is unavailable", result.stderr)

    def test_open_requests_requires_one_item_and_excludes_other_views(self):
        absent = self.view("--open-requests")
        self.assertEqual(absent.returncode, 1)
        self.assertEqual(absent.stdout, "")
        self.assertIn("requires --item", absent.stderr)
        repeated = self.view("--item", ITEM_A, "--item", ITEM_B, "--open-requests")
        self.assertEqual(repeated.returncode, 1)
        self.assertEqual(repeated.stdout, "")
        self.assertIn("only one --item", repeated.stderr)
        conflict = self.view("--item", ITEM_A, "--open-requests", "--status", "open")
        self.assertEqual(conflict.returncode, 1)
        self.assertEqual(conflict.stdout, "")
        self.assertIn("cannot be combined", conflict.stderr)

    def test_open_request_result_refuses_pending_mutation_without_recovery(self):
        queue = self.configure_open_request_queues()
        requests = VIEW.work_open_requests
        item = self.make_item("open-result-pending-mutation", "Blocked item", "Description")
        self.store.transition(item, expected_rev=1, status="doing", actor="worker",
                              reason="Claimed")
        self.store.transition(
            item, expected_rev=2, status="blocked", actor="worker", reason="Waiting",
            wait={"kind": "deadline", "at": "2035-01-01T00:00:00+00:00"})
        converted = self.convert_chain_in_process(item)
        self.assertEqual(converted.returncode, 0, converted.stderr)

        existing_id, pending_id = "c" * 32, "d" * 32
        existing = queue.append(
            requests.REQUESTS,
            {"item": item, "expected_rev": 3, "reason": "Existing request"},
            "operator", id=existing_id)
        intent = self.project.root / "queues" / "intent.json"
        original_recover = queue._recover

        def interrupt_after_intent():
            if intent.exists():
                raise RuntimeError("simulated interruption after durable append intent")
            return original_recover()

        with patch.object(queue, "_recover", side_effect=interrupt_after_intent):
            with self.assertRaisesRegex(RuntimeError, "simulated interruption"):
                queue.append(
                    requests.REQUESTS,
                    {"item": item, "expected_rev": 3, "reason": "Pending request"},
                    "operator", id=pending_id)

        intent_before = intent.read_bytes()
        head_before = queue._stored_head(requests.REQUESTS)
        existing_delivery = queue.delivered(requests.REQUESTS, existing["seq"], "operator")
        pending_delivery = queue.delivered(requests.REQUESTS, head_before + 1, "operator")
        self.assertEqual(head_before, existing["seq"])
        self.assertTrue(existing_delivery)
        self.assertFalse(pending_delivery)

        report = self.view("--open-request-result", existing_id)
        self.assertEqual(report.returncode, 1)
        self.assertEqual(report.stdout, "")
        self.assertIn("Queue mutation awaits recovery", report.stderr)
        self.assertTrue(intent.exists())
        self.assertEqual(intent.read_bytes(), intent_before)
        self.assertEqual(queue._stored_head(requests.REQUESTS), head_before)
        self.assertEqual(queue.delivered(requests.REQUESTS, existing["seq"], "operator"),
                         existing_delivery)
        self.assertFalse(queue.delivered(requests.REQUESTS, head_before + 1, "operator"))

    def test_open_request_result_view_is_exact_and_non_consuming(self):
        queue = self.configure_open_request_queues()
        requests = VIEW.work_open_requests

        def blocked_item(key):
            item = self.make_item(key, "Blocked item", "Description")
            self.store.transition(item, expected_rev=1, status="doing", actor="worker",
                                  reason="Claimed")
            self.store.transition(
                item, expected_rev=2, status="blocked", actor="worker", reason="Waiting",
                wait={"kind": "deadline", "at": "2035-01-01T00:00:00+00:00"})
            converted = self.convert_chain_in_process(item)
            self.assertEqual(converted.returncode, 0, converted.stderr)
            return item

        pending_item = blocked_item("open-result-pending")
        pending_id = "a" * 32
        pending_request = queue.append(
            requests.REQUESTS,
            {"item": pending_item, "expected_rev": 3, "reason": "Please reopen"},
            "operator", id=pending_id)
        pending_heads = {name: queue._stored_head(name) for name in (
            "work", requests.REQUESTS, requests.RESULTS)}
        pending_deliveries = {seq: queue.delivered("work", seq, "operator")
                              for seq in range(1, pending_heads["work"] + 1)}
        pending_request_delivery = queue.delivered(
            requests.REQUESTS, pending_request["seq"], "operator")
        pending_store_record = self.store.current(pending_item)
        pending = self.view("--open-request-result", pending_id)
        self.assertEqual(pending.returncode, 0, pending.stderr)
        pending_report = json.loads(pending.stdout)["open_request_result"]
        self.assertEqual(pending_report["request"], {"item": pending_item, "expected_rev": 3})
        self.assertEqual(pending_report["result_id"], requests.result_id(pending_id))
        self.assertEqual(pending_report["coverage"],
                         "exact_request_and_result_ids_selected_thread_only")
        self.assertFalse(pending_report["source_coverage_proved"])
        self.assertEqual(pending_report["result_state"], "not_present_at_read")
        self.assertIsNone(pending_report["result"])
        self.assertEqual(pending_report["current"], {"rev": 3, "status": "blocked"})
        self.assertTrue(pending_report["thread_found"])
        self.assertEqual(
            {name: queue._stored_head(name) for name in pending_heads}, pending_heads)
        self.assertEqual(
            {seq: queue.delivered("work", seq, "operator") for seq in pending_deliveries},
            pending_deliveries)
        self.assertEqual(queue.delivered(requests.REQUESTS, pending_request["seq"], "operator"),
                         pending_request_delivery)
        self.assertEqual(self.store.current(pending_item), pending_store_record)

        invalid_result = queue.append(
            requests.RESULTS,
            {"request": "e" * 32, "item": pending_item, "expected_rev": 3,
             "outcome": "missing"},
            "role:worker", id=requests.result_id(pending_id), refs=[pending_id])
        malformed = self.view("--open-request-result", pending_id)
        self.assertEqual(malformed.returncode, 1)
        self.assertEqual(malformed.stdout, "")
        queue.remove(invalid_result["id"], "operator")
        removed_result = self.view("--open-request-result", pending_id)
        self.assertEqual(removed_result.returncode, 1)
        self.assertEqual(removed_result.stdout, "")
        queue.remove(pending_request["id"], "operator")
        removed_request = self.view("--open-request-result", pending_id)
        self.assertEqual(removed_request.returncode, 1)
        self.assertEqual(removed_request.stdout, "")

        opened_item = blocked_item("open-result-opened")
        opened_id = "b" * 32
        request_row = queue.append(
            requests.REQUESTS,
            {"item": opened_item, "expected_rev": 3, "reason": "Open after check"},
            "operator", id=opened_id)
        lookup = lambda key: queue.message(key, "operator")

        def query(args):
            return query_queue(queue, args["queue"], "operator", query=args["query"],
                               cursor=args.get("cursor"))

        before = VIEW.project_thread(query, opened_item, SCHEMA, message_lookup=lookup)
        transition, _ = requests.plan_open_request(request_row, before, result=None)
        queue.append("work", actor="role:worker", **transition)
        after = VIEW.project_thread(query, opened_item, SCHEMA, message_lookup=lookup)
        recovered_transition, result = requests.plan_open_request(
            request_row, after, result=None)
        self.assertIsNone(recovered_transition)
        result_row = queue.append(requests.RESULTS, actor="role:worker", **result)
        handled_heads = {name: queue._stored_head(name) for name in (
            "work", requests.REQUESTS, requests.RESULTS)}
        handled_deliveries = {seq: queue.delivered("work", seq, "operator")
                              for seq in range(1, handled_heads["work"] + 1)}
        request_delivery = queue.delivered(requests.REQUESTS, request_row["seq"], "operator")
        result_delivery = queue.delivered(requests.RESULTS, result_row["seq"], "operator")
        handled_store_record = self.store.current(opened_item)
        handled = self.view("--open-request-result", opened_id)
        self.assertEqual(handled.returncode, 0, handled.stderr)
        handled_report = json.loads(handled.stdout)["open_request_result"]
        self.assertEqual(handled_report["coverage"],
                         "exact_request_and_result_ids_selected_thread_only")
        self.assertFalse(handled_report["source_coverage_proved"])
        self.assertEqual(handled_report["result_state"], "live")
        self.assertEqual(handled_report["result"]["outcome"], "opened")
        self.assertEqual(handled_report["result"]["id"], result["id"])
        self.assertEqual(handled_report["result"]["transition"], transition["id"])
        self.assertEqual(handled_report["current"], {"rev": 4, "status": "open"})
        self.assertEqual(
            {name: queue._stored_head(name) for name in handled_heads}, handled_heads)
        self.assertEqual(
            {seq: queue.delivered("work", seq, "operator") for seq in handled_deliveries},
            handled_deliveries)
        self.assertEqual(queue.delivered(requests.REQUESTS, request_row["seq"], "operator"),
                         request_delivery)
        self.assertEqual(queue.delivered(requests.RESULTS, result_row["seq"], "operator"),
                         result_delivery)
        self.assertEqual(self.store.current(opened_item), handled_store_record)

        missing = self.view("--open-request-result", "c" * 32)
        self.assertEqual(missing.returncode, 1)
        self.assertEqual(missing.stdout, "")
        self.assertIn("missing or unavailable", missing.stderr)
        conflict = self.view("--open-request-result", opened_id, "--status", "open")
        self.assertEqual(conflict.returncode, 1)
        self.assertEqual(conflict.stdout, "")
        self.assertIn("cannot be combined", conflict.stderr)

        views = (("--open-request-result", opened_id),
                 ("--item", opened_item, "--open-requests"))
        before_retirement = [self.view(*args) for args in views]
        with retired_store(self.project):
            retired = [self.view(*args) for args in views]
        def stable(output):
            def strip(value):
                if isinstance(value, dict):
                    return {key: strip(item) for key, item in value.items() if key != "request_view_at"}
                if isinstance(value, list):
                    return [strip(item) for item in value]
                return value
            return strip(json.loads(output))

        for args, current, after in zip(views, before_retirement, retired):
            with self.subTest(args=args):
                self.assertEqual(after.returncode, current.returncode, after.stderr)
                self.assertEqual(stable(after.stdout), stable(current.stdout))

    def test_open_request_views_scope_refusal_checks_to_found_thread(self):
        queue = self.configure_open_request_queues()
        requests = VIEW.work_open_requests

        def item(key, *, blocked=False):
            item_id = self.make_item(key, "Open-request item", "Description")
            if blocked:
                self.store.transition(item_id, expected_rev=1, status="doing", actor="worker",
                                      reason="Claimed")
                self.store.transition(
                    item_id, expected_rev=2, status="blocked", actor="worker",
                    reason="Waiting", wait={"kind": "deadline",
                                             "at": "2035-01-01T00:00:00+00:00"})
            converted = self.convert_chain_in_process(item_id)
            self.assertEqual(converted.returncode, 0, converted.stderr)
            return item_id

        def result_for(item_id, request_id, expected_rev, outcome, observed_rev):
            queue.append(requests.REQUESTS,
                         {"item": item_id, "expected_rev": expected_rev,
                          "reason": "Please reopen"},
                         "operator", id=request_id)
            return queue.append(
                requests.RESULTS, actor="role:worker",
                **requests._result(request_id, item_id, expected_rev, outcome, observed_rev))

        future_item = item("open-request-future-revision")
        future_id = "d" * 32
        result_for(future_item, future_id, 1, "stale", 25)
        for args in (("--open-request-result", future_id),
                     ("--item", future_item, "--open-requests")):
            with self.subTest(args=args):
                output = self.view(*args)
                self.assertEqual(output.returncode, 1)
                self.assertEqual(output.stdout, "")
                self.assertIn("replayed work thread", output.stderr)

        blocked_item = item("open-request-nonblocked-contradiction", blocked=True)
        blocked_id = "e" * 32
        result_for(blocked_item, blocked_id, 3, "nonblocked", 3)
        for args in (("--open-request-result", blocked_id),
                     ("--item", blocked_item, "--open-requests")):
            with self.subTest(args=args):
                output = self.view(*args)
                self.assertEqual(output.returncode, 1)
                self.assertEqual(output.stdout, "")
                self.assertIn("replayed work thread", output.stderr)

        nonblocked_item = item("open-request-nonblocked-control")
        nonblocked_id = "f" * 32
        result_for(nonblocked_item, nonblocked_id, 1, "nonblocked", 1)
        self.store.transition(nonblocked_item, expected_rev=1, status="doing", actor="worker",
                              reason="Claimed")
        self.store.transition(
            nonblocked_item, expected_rev=2, status="blocked", actor="worker",
            reason="Waiting", wait={"kind": "deadline",
                                     "at": "2035-01-01T00:00:00+00:00"})
        converted = self.convert_chain_in_process(nonblocked_item)
        self.assertEqual(converted.returncode, 0, converted.stderr)
        exact = self.view("--open-request-result", nonblocked_id)
        self.assertEqual(exact.returncode, 0, exact.stderr)
        self.assertEqual(json.loads(exact.stdout)["open_request_result"]["result"]["outcome"],
                         "nonblocked")
        per_item = self.view("--item", nonblocked_item, "--open-requests")
        self.assertEqual(per_item.returncode, 0, per_item.stderr)
        requests_report = json.loads(per_item.stdout)["open_requests"]
        self.assertEqual(len(requests_report["requests"]), 1)
        self.assertEqual(requests_report["requests"][0]["result"]["outcome"], "nonblocked")

        # Without an exact work thread, the request/result binding is still
        # reportable, but its refusal claim cannot be checked against history. The
        # exact miss is not source-absence evidence.
        orphan_item = "wi_" + "9" * 32
        orphan_id = "7" * 32
        result_for(orphan_item, orphan_id, 1, "stale", 2)
        queues = ("work", requests.REQUESTS, requests.RESULTS)
        heads = {name: queue._stored_head(name) for name in queues}
        deliveries = {name: {seq: queue.delivered(name, seq, "operator")
                             for seq in range(1, heads[name] + 1)} for name in queues}
        source_records = self.store.current_items()
        self.assertFalse(any(record["id"] == orphan_item for record in source_records))
        for args in (("--open-request-result", orphan_id),
                     ("--item", orphan_item, "--open-requests")):
            with self.subTest(args=args):
                output = self.view(*args)
                self.assertEqual(output.returncode, 0, output.stderr)
                report = json.loads(output.stdout)
                if args[0] == "--open-request-result":
                    detail = report["open_request_result"]
                    result_state, result_summary = detail["result_state"], detail["result"]
                else:
                    detail = report["open_requests"]
                    self.assertEqual(len(detail["requests"]), 1)
                    request_result = detail["requests"][0]
                    result_state = request_result["result_state"]
                    result_summary = request_result["result"]
                self.assertFalse(detail["thread_found"])
                self.assertIsNone(detail["current"])
                self.assertFalse(detail["source_coverage_proved"])
                self.assertEqual(result_state, "live")
                self.assertEqual(result_summary["id"], requests.result_id(orphan_id))
                self.assertEqual(result_summary["outcome"], "stale")
                self.assertEqual(result_summary["observed_rev"], 2)

        self.assertEqual({name: queue._stored_head(name) for name in queues}, heads)
        self.assertEqual({name: {seq: queue.delivered(name, seq, "operator")
                                 for seq in range(1, heads[name] + 1)} for name in queues},
                         deliveries)
        self.assertEqual(self.store.current_items(), source_records)

    def test_open_requests_inventory_is_exact_bounded_and_non_consuming(self):
        queue = self.configure_open_request_queues()
        requests = VIEW.work_open_requests

        def blocked_item(key):
            item = self.make_item(key, "Blocked item", "Description")
            self.store.transition(item, expected_rev=1, status="doing", actor="worker",
                                  reason="Claimed")
            self.store.transition(
                item, expected_rev=2, status="blocked", actor="worker", reason="Waiting",
                wait={"kind": "deadline", "at": "2035-01-01T00:00:00+00:00"})
            converted = self.convert_chain_in_process(item)
            self.assertEqual(converted.returncode, 0, converted.stderr)
            return item

        item = blocked_item("open-requests-main")
        empty_names = ("work", requests.REQUESTS, requests.RESULTS)
        empty_heads = {name: queue._stored_head(name) for name in empty_names}
        empty_delivery = self.project.root / "queues" / "work" / "delivery"
        empty_before = {path: path.read_bytes() for path in empty_delivery.rglob("*.json")}
        empty_record = self.store.current(item)
        empty_result = self.view("--item", item, "--open-requests")
        self.assertEqual(empty_result.returncode, 0, empty_result.stderr)
        empty = json.loads(empty_result.stdout)["open_requests"]
        self.assertEqual(empty["coverage"], "exact_item_request_index_only")
        self.assertIs(empty["source_coverage_proved"], False)
        self.assertTrue(empty["thread_found"])
        self.assertEqual(empty["current"], {"rev": 3, "status": "blocked"})
        self.assertEqual(empty["request_count"], 0)
        self.assertEqual(empty["requests"], [])
        self.assertEqual({name: queue._stored_head(name) for name in empty_names}, empty_heads)
        self.assertEqual({path: path.read_bytes() for path in empty_delivery.rglob("*.json")},
                         empty_before)
        self.assertEqual(self.store.current(item), empty_record)
        other_item = blocked_item("open-requests-other")
        pending_id, stale_id, other_id = "a" * 32, "b" * 32, "c" * 32
        pending = queue.append(
            requests.REQUESTS,
            {"item": item, "expected_rev": 3, "reason": "Still awaiting worker"},
            "operator", id=pending_id)
        stale = queue.append(
            requests.REQUESTS,
            {"item": item, "expected_rev": 2, "reason": "Older revision"},
            "operator", id=stale_id)
        queue.append(
            requests.REQUESTS,
            {"item": other_item, "expected_rev": 3, "reason": "Different item"},
            "operator", id=other_id)

        def query(args):
            return query_queue(queue, args["queue"], "operator", query=args["query"],
                               cursor=args.get("cursor"))

        lookup = lambda key: queue.message(key, "operator")
        thread = VIEW.project_thread(query, item, SCHEMA, message_lookup=lookup)
        transition, stale_result = requests.plan_open_request(stale, thread, result=None)
        self.assertIsNone(transition)
        self.assertEqual(stale_result["body"]["outcome"], "stale")
        self.assertEqual(stale_result["body"]["observed_rev"], 3)
        stale_receipt = queue.append(requests.RESULTS, actor="role:worker", **stale_result)
        transition, _ = requests.plan_open_request(pending, thread, result=None)
        self.assertIsNotNone(transition)
        queue.append("work", actor="role:worker", **transition)
        applied_thread = VIEW.project_thread(query, item, SCHEMA, message_lookup=lookup)
        self.assertEqual(applied_thread["item"]["status"], "open")
        self.assertEqual(applied_thread["item"]["rev"], 4)
        heads = {name: queue._stored_head(name) for name in
                 ("work", requests.REQUESTS, requests.RESULTS)}
        deliveries = {(name, seq): queue.delivered(name, seq, "operator")
                      for name, head in heads.items() for seq in range(1, head + 1)}
        store_record = self.store.current(item)

        output = self.view("--item", item, "--open-requests", "--pages", "1")
        self.assertEqual(output.returncode, 0, output.stderr)
        report = json.loads(output.stdout)["open_requests"]
        self.assertEqual(report["item"], item)
        self.assertEqual(report["coverage"], "exact_item_request_index_only")
        self.assertIs(report["source_coverage_proved"], False)
        self.assertTrue(report["thread_found"])
        self.assertEqual(report["current"], {"rev": 4, "status": "open"})
        self.assertEqual(report["request_count"], 2)
        by_id = {entry["id"]: entry for entry in report["requests"]}
        self.assertEqual(set(by_id), {pending_id, stale_id})
        self.assertEqual([entry["id"] for entry in report["requests"]], [stale_id, pending_id])
        self.assertEqual(by_id[pending_id]["expected_rev"], 3)
        self.assertEqual(by_id[pending_id]["reason"], "Still awaiting worker")
        self.assertEqual(by_id[pending_id]["result_id"], requests.result_id(pending_id))
        self.assertEqual(by_id[pending_id]["result_state"], "not_present_at_read")
        self.assertIsNone(by_id[pending_id]["result"])
        self.assertEqual(by_id[stale_id]["result_id"], stale_receipt["id"])
        self.assertEqual(by_id[stale_id]["result_state"], "live")
        self.assertEqual(by_id[stale_id]["result"]["outcome"], "stale")
        self.assertEqual(by_id[stale_id]["result"]["observed_rev"], 3)
        self.assertEqual({name: queue._stored_head(name) for name in heads}, heads)
        self.assertEqual({(name, seq): queue.delivered(name, seq, "operator")
                          for name, head in heads.items() for seq in range(1, head + 1)},
                         deliveries)
        self.assertEqual(self.store.current(item), store_record)

        # A request can be indexed before any exact work thread is observed.
        # Keep that separate from the request's absent result and do not infer
        # either item absence or request handling.
        orphan_item, orphan_id = "wi_" + "d" * 32, "e" * 32
        queue.append(requests.REQUESTS,
                     {"item": orphan_item, "expected_rev": 1, "reason": "Inspect thread"},
                     "operator", id=orphan_id)
        orphan = self.view("--item", orphan_item, "--open-requests")
        self.assertEqual(orphan.returncode, 0, orphan.stderr)
        orphan_report = json.loads(orphan.stdout)["open_requests"]
        self.assertFalse(orphan_report["thread_found"])
        self.assertIsNone(orphan_report["current"])
        self.assertEqual(orphan_report["request_count"], 1)
        self.assertEqual(orphan_report["requests"][0]["result_state"], "not_present_at_read")

        # The exact item query sees removals; it refuses rather than hiding them.
        queue.remove(pending["id"], "operator")
        removed = self.view("--item", item, "--open-requests")
        self.assertEqual(removed.returncode, 1)
        self.assertEqual(removed.stdout, "")
        self.assertIn("removed open request", removed.stderr)

    def test_open_requests_accepts_due_delayed_index_rows(self):
        policy = (ROOT / "examples" / "development" / "queues.toml").read_text(encoding="utf-8")
        start = policy.index("[queues.work_open_requests]")
        end = policy.index("[queues.work_wait_results]", start)
        config = self.file.read_text(encoding="utf-8")
        self.file.write_text(config.rstrip() + "\n\n" + policy[start:end], encoding="utf-8")
        self.config = load(self.file)
        self.project = Project(self.config, self.project.name)
        self.project.kernel_queues.append(
            VIEW.work_open_requests.REQUESTS,
            {"item": ITEM_A, "expected_rev": 1, "reason": "Delayed request"},
            "operator", id="c" * 32, deliver_at="2000-01-01T00:00:00+00:00")
        result = self.view("--item", ITEM_A, "--open-requests")
        self.assertEqual(result.returncode, 0, result.stderr)
        request = json.loads(result.stdout)["open_requests"]["requests"][0]
        self.assertEqual(request["id"], "c" * 32)
        self.assertEqual(request["reason"], "Delayed request")

    def test_open_requests_refuses_delayed_index_rows(self):
        policy = (ROOT / "examples" / "development" / "queues.toml").read_text(encoding="utf-8")
        start = policy.index("[queues.work_open_requests]")
        end = policy.index("[queues.work_wait_results]", start)
        config = self.file.read_text(encoding="utf-8")
        self.file.write_text(config.rstrip() + "\n\n" + policy[start:end], encoding="utf-8")
        self.config = load(self.file)
        self.project = Project(self.config, self.project.name)
        self.project.kernel_queues.append(
            VIEW.work_open_requests.REQUESTS,
            {"item": ITEM_A, "expected_rev": 1, "reason": "Delayed request"},
            "operator", id="d" * 32, deliver_at="2035-01-01T00:00:00+00:00")
        result = self.view("--item", ITEM_A, "--open-requests")
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stdout, "")
        self.assertIn("delayed open request", result.stderr)

    def test_open_requests_refuses_index_rows_for_another_item(self):
        raw = {"seq": 1, "queue": VIEW.work_open_requests.REQUESTS,
               "id": "e" * 32, "author": "operator", "at": event_time(1),
               "deliver_at": None, "removed": False,
               "message": {"body": {"item": ITEM_B, "expected_rev": 1,
                                     "reason": "Mismatched index row"}, "refs": []}}
        page = {"view_at": event_time(2), "next": None, "pending": False,
                "more": False, "count": 1, "rows": [raw]}
        with self.assertRaisesRegex(VIEW.ConversionError, "outside the exact item scope"):
            VIEW.open_requests_report(ITEM_A, lambda _query: page, SCHEMA,
                                      lambda _message_id: None, page_limit=1)

    def test_open_requests_paginates_and_refuses_unexhausted_index(self):
        policy = (ROOT / "examples" / "development" / "queues.toml").read_text(encoding="utf-8")
        start = policy.index("[queues.work_open_requests]")
        end = policy.index("[queues.work_wait_results]", start)
        config = self.file.read_text(encoding="utf-8")
        self.file.write_text(config.rstrip() + "\n\n" + policy[start:end], encoding="utf-8")
        self.config = load(self.file)
        self.project = Project(self.config, self.project.name)
        queue = self.project.kernel_queues
        requests = VIEW.work_open_requests
        ids = [f"{index + 1:032x}" for index in range(65)]
        for identifier in ids:
            queue.append(requests.REQUESTS,
                         {"item": ITEM_A, "expected_rev": 1, "reason": "Bounded request"},
                         "operator", id=identifier)
        queue_names = ("work", requests.REQUESTS, requests.RESULTS)
        heads = {name: queue._stored_head(name) for name in queue_names}

        def delivery_facts():
            return {
                (name, seq, principal): queue.delivered(name, seq, principal)
                for name, head in heads.items() for seq in range(1, head + 1)
                for principal in ("operator", "role:worker")
            }

        deliveries = delivery_facts()
        paginated = self.view("--item", ITEM_A, "--open-requests", "--pages", "2")
        self.assertEqual(paginated.returncode, 0, paginated.stderr)
        report = json.loads(paginated.stdout)["open_requests"]
        self.assertEqual(report["coverage"], "exact_item_request_index_only")
        self.assertIs(report["source_coverage_proved"], False)
        self.assertFalse(report["thread_found"])
        self.assertIsNone(report["current"])
        self.assertEqual(report["request_count"], 65)
        self.assertEqual([row["id"] for row in report["requests"]], list(reversed(ids)))
        self.assertTrue(all(row["result_state"] == "not_present_at_read"
                            for row in report["requests"]))

        refused = self.view("--item", ITEM_A, "--open-requests", "--pages", "1")
        self.assertEqual(refused.returncode, 1)
        self.assertEqual(refused.stdout, "")
        self.assertIn("exceeds 1 pages", refused.stderr)
        self.assertEqual({name: queue._stored_head(name) for name in queue_names}, heads)
        self.assertEqual(delivery_facts(), deliveries)

    def test_worker_query_replays_a_sealed_chain_without_delivery(self):
        ctx = self.context("worker")  # Uses shipped queues capability and work read ACL.
        queue = self.project.kernel_queues
        queue.append("work", row("item", ITEM_B, 1, 1)["body"], "operator")
        checks = ["check-a", "check-b"]
        wait = {"kind": "outside_fact", "source": "release", "queue": "notices",
                "fact": "Release installed"}
        events = [row("item", ITEM_A, 1, 2),
                  row("transition", ITEM_A, 2, 3, status="doing", checks=checks),
                  row("wait", ITEM_A, 2, 4, status="doing", body=json.dumps(wait))]
        previous = []
        for event in events:
            body = event["body"]
            event["id"] = CONVERTER.chain_message_id(ITEM_A, body["rev"], body["kind"])
            event["refs"] = previous
            previous = [event["id"]]
        manifest = VIEW.chain_manifest(events)
        seal = row("transition", ITEM_A, 2, 5, status="doing", refs=previous,
                   reason=VIEW.CHAIN_SEAL_REASON, body=canonical(manifest).decode().rstrip("\n"))
        seal["id"] = VIEW.chain_seal_id(ITEM_A, manifest["count"], manifest["digest"])
        chain = [*events, seal]
        for event in chain:
            queue.append("work", event["body"], "host", id=event["id"], refs=event["refs"])

        delivery = self.project.root / "queues" / "work" / "delivery"
        before = set(delivery.rglob("*.json"))
        self.assertTrue(before)  # Operator appends credit the author, not the worker.
        pages = query_pages(ctx, item_query(ITEM_A, limit=1))

        self.assertGreater(len(pages), 1)
        self.assertEqual([entry for _, page in pages for entry in page["rows"]], [
            {"seq": event["seq"], "id": event["id"], "author": "host",
             "removed": False,
             "message": {"body": event["body"], "refs": event["refs"]}}
            for event in reversed(chain)
        ])
        self.assertEqual(VIEW.project_query_pages(pages, ITEM_A, SCHEMA),
                         [{**events[1]["body"], "wait": wait}])
        self.assertEqual(set(delivery.rglob("*.json")), before)

    def test_worker_query_includes_pending_messages_and_fails_closed_until_due(self):
        ctx = self.context("worker")
        queue = self.project.kernel_queues
        created = "2029-12-31T00:00:00+00:00"
        seed = queue.append(
            "work", {"kind": "item", "item": ITEM_A, "rev": 1,
                    "title": "Pending thread", "status": "open"},
            "role:worker", now=created)
        unrelated = {"kind": "item", "item": ITEM_B, "rev": 1,
                     "title": "Other thread", "status": "open"}
        due_at = "2030-01-02T00:00:00+00:00"
        for _ in range(67):
            queue.append("work", unrelated, "operator", deliver_at=due_at, now=created)
        args = item_query(ITEM_A, limit=1)
        with patch("mizu.kernel.queue_query.now", return_value="2030-01-01T00:00:00+00:00"):
            with patch.object(queue, "_message", wraps=queue._message) as reads:
                before = query_pages(ctx, args)
                self.assertEqual(reads.call_args_list, [call("work", seed["seq"])])
            self.assertEqual(VIEW.project_query_pages(before, ITEM_A, SCHEMA), [seed["body"]])
            self.assertEqual(len(before), 1)
            delayed = queue.append(
                "work", {"kind": "transition", "item": ITEM_A, "rev": 2,
                         "title": "Pending thread", "status": "doing",
                         "holder": "role:worker"},
                "role:worker", refs=[seed["id"]], deliver_at=due_at, now=created)
            pages = query_pages(ctx, args)
            self.assertEqual(pages[0][1]["rows"], [{"seq": delayed["seq"], "id": delayed["id"],
                                                   "author": "role:worker",
                                                   "removed": False, "message": None}])
            with self.assertRaisesRegex(VIEW.ConversionError, "removed, null"):
                VIEW.project_query_pages(pages, ITEM_A, SCHEMA)
            scalars = ctx.handle("queue_query", item_query(ITEM_A, select=("seq", "body.item", "body.kind")))
            self.assertEqual(scalars["rows"][0], {"seq": delayed["seq"], "body.item": None, "body.kind": None})

        delivery = self.project.root / "queues" / "work" / "delivery"
        with patch("mizu.kernel.queue_query.now", return_value=due_at):
            # The continuation keeps its original view time across the deadline.
            continued = ctx.handle("queue_query", {**args, "cursor": pages[0][1]["next"]})
            self.assertEqual(continued, pages[1][1])

            def measured_replay():
                credited = set(delivery.rglob("*.json"))
                with patch.object(queue, "_message", wraps=queue._message) as reads:
                    result = query_pages(ctx, args)
                    self.assertEqual(reads.call_args_list, [call("work", delayed["seq"]), call("work", seed["seq"])])
                self.assertEqual(len(result), 2)
                self.assertEqual(VIEW.project_query_pages(result, ITEM_A, SCHEMA), [delayed["body"]])
                self.assertEqual(set(delivery.rglob("*.json")), credited)
                return [page["rows"] for _, page in result]

            baseline = measured_replay()
            for n in range(67):
                queue.append("work", unrelated, "operator", deliver_at=due_at if n % 2 == 0 else None,
                             now=created)
            self.assertEqual(measured_replay(), baseline)

    def test_worker_item_replay_ignores_unrelated_tombstones_but_fails_closed_on_own(self):
        ctx = self.context("worker")
        queue = self.project.kernel_queues
        seed = queue.append("work", {"kind": "item", "item": ITEM_A, "rev": 1,
                                     "title": "Active thread", "status": "open"}, "role:worker")
        transition = queue.append(
            "work", {"kind": "transition", "item": ITEM_A, "rev": 2,
                    "title": "Active thread", "status": "blocked",
                    "holder": "role:worker"},
            "role:worker", refs=[seed["id"]])
        wait = {"kind": "code_change"}
        queue.append(
            "work", {"kind": "wait", "item": ITEM_A, "rev": 2,
                    "title": "Active thread", "status": "blocked", "body": json.dumps(wait)},
            "role:worker", refs=[transition["id"]])

        retired_seed = queue.append(
            "work", {"kind": "item", "item": ITEM_B, "rev": 1,
                    "title": "Retired thread", "status": "open"}, "operator")
        retired_transition = queue.append(
            "work", {"kind": "transition", "item": ITEM_B, "rev": 2,
                    "title": "Retired thread", "status": "dropped"},
            "operator", refs=[retired_seed["id"]])
        retired_completion = queue.append(
            "work", {"kind": "completion", "item": ITEM_B, "rev": 2,
                    "title": "Retired thread", "status": "dropped", "reason": "Retired"},
            "operator", refs=[retired_transition["id"]])
        for message in (retired_seed, retired_transition, retired_completion):
            queue.remove(message["id"], "operator")

        delivery = self.project.root / "queues" / "work" / "delivery"
        before = set(delivery.rglob("*.json"))
        active_pages = query_pages(ctx, item_query(ITEM_A, limit=1))
        self.assertEqual(VIEW.project_query_pages(active_pages, ITEM_A, SCHEMA),
                         [{**transition["body"], "wait": wait}])
        removed_pages = query_pages(ctx, item_query(ITEM_B, limit=1))
        with self.assertRaisesRegex(VIEW.ConversionError, "removed, null"):
            VIEW.project_query_pages(removed_pages, ITEM_B, SCHEMA)
        self.assertEqual(set(delivery.rglob("*.json")), before)

    def test_worker_query_keeps_aged_removed_tail_unknown_until_thread_is_gone(self):
        ctx = self.context("worker")
        queue = self.project.kernel_queues
        created = "2020-01-01T00:00:00+00:00"
        seed_body = {"kind": "item", "item": ITEM_A, "rev": 1,
                     "title": "Active thread", "status": "open"}
        seed_id = "1" * 32
        seed = queue.append("work", seed_body, "role:worker", id=seed_id, now=created)
        tail_body = {"kind": "transition", "item": ITEM_A, "rev": 2,
                     "title": "Active thread", "status": "doing",
                     "holder": "role:worker"}
        tail_id = "2" * 32
        tail = queue.append("work", tail_body, "role:worker", id=tail_id,
                            refs=[seed_id], now=created)
        unrelated_body = {"kind": "item", "item": ITEM_B, "rev": 1,
                          "title": "Other thread", "status": "open"}
        unrelated_id = "3" * 32
        unrelated = queue.append("work", unrelated_body, "role:worker",
                                 id=unrelated_id, now=created)
        args = item_query(ITEM_A, limit=1)
        self.assertEqual(VIEW.project_query_pages(query_pages(ctx, args), ITEM_A, SCHEMA),
                         [tail_body])

        queue.remove(tail_id, "operator", now=created)
        with patch("mizu.kernel.queue_query.now", return_value=created):
            recent = query_pages(ctx, args)
            with self.assertRaisesRegex(VIEW.ConversionError, "removed, null"):
                VIEW.project_query_pages(recent, ITEM_A, SCHEMA)

        aged = "2020-03-01T00:00:00+00:00"
        with patch("mizu.kernel.queue_query.now", return_value=aged):
            aged_pages = query_pages(ctx, args)
            with self.assertRaisesRegex(VIEW.ConversionError, "removed, null"):
                VIEW.project_query_pages(aged_pages, ITEM_A, SCHEMA)
            other = query_pages(ctx, item_query(ITEM_B))
            self.assertEqual(VIEW.project_query_pages(other, ITEM_B, SCHEMA),
                             [unrelated["body"]])
        self.assertIsNotNone(queue._id_pointer(tail_id))
        self.assertEqual(queue._id_pointer(tail_id)["retained_refs"],
                         [[seed_id, "work", seed["seq"]]])

        queue.remove(seed_id, "operator", now=aged)
        end_of_life = "2020-05-01T00:00:00+00:00"
        for _ in range(4):
            with patch("mizu.kernel.queue_query.now", return_value=end_of_life):
                final_pages = query_pages(ctx, args)
            if not any(page["rows"] for _, page in final_pages):
                break
        self.assertEqual(VIEW.project_query_pages(final_pages, ITEM_A, SCHEMA), [])
        self.assertIsNone(queue._id_pointer(seed_id))
        self.assertIsNone(queue._id_pointer(tail_id))
        self.assertIsNone(queue._removed("work", seed["seq"]))
        self.assertIsNone(queue._removed("work", tail["seq"]))

    def test_worker_query_keeps_removed_inventory_bridge_until_all_stale_rows_are_gone(self):
        ctx = self.context("worker")
        queue = self.project.kernel_queues
        queue.queues["work"] = replace(queue.queues["work"], operation_retain_days=30)
        created = "2020-01-01T00:00:00+00:00"
        target_removed = "2020-02-15T00:00:00+00:00"
        aged = "2020-03-01T00:00:00+00:00"
        final = "2020-07-01T00:00:00+00:00"
        body = row("item", ITEM_A, 1, 1)["body"]
        stale = []
        for rev, status in ((1, "open"), (2, "doing")):
            snapshot = {**body, "rev": rev, "status": status}
            identifier = CONVERTER.legacy_inventory_id(ITEM_A, rev, snapshot["status"])
            stale.append(queue.append("work", snapshot, "host", id=identifier, now=created))
        current = {**body, "rev": 2, "status": "doing"}
        other = {**body, "item": ITEM_B}
        args = item_query(ITEM_A, limit=1)
        queue.append("work", other, "host", id=CONVERTER.inventory_id(other, []), now=created)
        with patch("mizu.kernel.queue_query.now", return_value=created):
            self.assertEqual(VIEW.project_query_pages(query_pages(ctx, args), ITEM_A, SCHEMA), [])
            bridge = CONVERTER.inventory_plan(queue, current)
            self.assertEqual(bridge["refs"], [entry["id"] for entry in reversed(stale)])
            queue.append("work", current, "host", id=bridge["id"], refs=bridge["refs"], now=created)
            self.assertEqual(VIEW.project_query_pages(query_pages(ctx, args), ITEM_A, SCHEMA), [current])
            # Superseded stale candidates stay ignored while their live bridge survives.
            queue.remove(stale[0]["id"], "operator", now=created)
            self.assertEqual(VIEW.project_query_pages(query_pages(ctx, args), ITEM_A, SCHEMA), [current])
            other_pages = query_pages(ctx, item_query(ITEM_B))
            self.assertEqual(VIEW.project_query_pages(other_pages, ITEM_B, SCHEMA), [other])

        # Expire one target before the bridge, but let the second target's
        # newer removal keep its identity alive at the first aged query.
        queue.remove(bridge["id"], "operator", now=created)
        queue.remove(stale[1]["id"], "operator", now=target_removed)
        with patch("mizu.kernel.queue_query.now", return_value=aged):
            pages = query_pages_after_retention(ctx, args)
            rows = {r["id"]: r for _, page in pages for r in page["rows"]}
            self.assertIsNone(queue._id_pointer(stale[0]["id"]))
            self.assertIsNotNone(queue._id_pointer(stale[1]["id"]))
            self.assertIs(rows[stale[1]["id"]]["removed"], True)
            self.assertIs(rows[bridge["id"]]["removed"], True)
            self.assertFalse(any(not record["removed"] for record in rows.values()))
            with self.assertRaisesRegex(VIEW.ConversionError, "removed, null"):
                VIEW.project_query_pages(pages, ITEM_A, SCHEMA)
            other_pages = query_pages(ctx, item_query(ITEM_B))
            self.assertEqual(VIEW.project_query_pages(other_pages, ITEM_B, SCHEMA), [other])

        with patch("mizu.kernel.queue_query.now", return_value=final):
            for _ in range(4):
                pages = query_pages_after_retention(ctx, args)
                if not any(page["rows"] for _, page in pages):
                    break
        self.assertFalse(any(page["rows"] for _, page in pages))
        self.assertEqual(VIEW.project_query_pages(pages, ITEM_A, SCHEMA), [])
        self.assertIsNone(queue._id_pointer(bridge["id"]))
        self.assertIsNone(queue._id_pointer(stale[1]["id"]))

    def test_inventory_bridge_holds_archival_chains_and_independent_projections(self):
        ctx = self.context("worker")
        queue = self.project.kernel_queues
        queue.queues["work"] = replace(queue.queues["work"], operation_retain_days=1)
        created = "2035-01-01T00:00:00+00:00"
        removed = "2035-01-01T00:00:01+00:00"
        aged = "2035-01-03T00:00:00+00:00"
        v2_retirement = "2035-01-05T00:00:00+00:00"
        final = "2035-01-08T00:00:00+00:00"

        seed_body = {"kind": "item", "item": ITEM_A, "rev": 1,
                     "title": "Archival chain", "status": "open"}
        seed_id = CONVERTER.legacy_chain_message_id(ITEM_A, 1, "item")
        queue.append("work", seed_body, "host", id=seed_id, refs=[], now=created)
        transition_body = {"kind": "transition", "item": ITEM_A, "rev": 2,
                           "title": "Archival chain", "status": "doing"}
        transition_id = CONVERTER.legacy_chain_message_id(ITEM_A, 2, "transition")
        queue.append("work", transition_body, "host", id=transition_id,
                     refs=[seed_id], now=created)

        sealed_seed = {"kind": "item", "item": ITEM_A, "rev": 1,
                       "title": "Sealed chain", "status": "open"}
        sealed_seed_id = CONVERTER.chain_message_id(ITEM_A, 1, "item")
        sealed_transition = {"kind": "transition", "item": ITEM_A, "rev": 2,
                             "title": "Sealed chain", "status": "doing"}
        sealed_transition_id = CONVERTER.chain_message_id(ITEM_A, 2, "transition")
        sealed_events = [
            {"id": sealed_seed_id, "body": sealed_seed, "refs": []},
            {"id": sealed_transition_id, "body": sealed_transition,
             "refs": [sealed_seed_id]},
        ]
        manifest = VIEW.chain_manifest(sealed_events)
        for event in sealed_events:
            queue.append("work", event["body"], "host", id=event["id"],
                         refs=event["refs"], now=created)
        seal_body = {"kind": "transition", "item": ITEM_A, "rev": 2,
                     "title": "Sealed chain", "status": "doing",
                     "reason": VIEW.CHAIN_SEAL_REASON,
                     "body": canonical(manifest).decode("utf-8").rstrip("\n")}
        seal_id = VIEW.chain_seal_id(ITEM_A, manifest["count"], manifest["digest"])
        queue.append("work", seal_body, "host", id=seal_id,
                     refs=[sealed_transition_id], now=created)

        stale = []
        for rev, status in ((1, "open"), (2, "doing")):
            body = {"kind": "item", "item": ITEM_A, "rev": rev,
                    "title": f"Independent projection {rev}", "status": status}
            identifier = CONVERTER.inventory_id(body, [])
            stale.append(queue.append("work", body, "host", id=identifier,
                                      refs=[], now=created))
        other = {"kind": "item", "item": ITEM_B, "rev": 1,
                 "title": "Unrelated", "status": "open"}
        other_id = CONVERTER.inventory_id(other, [])
        queue.append("work", other, "host", id=other_id, refs=[], now=created)
        current = {"kind": "item", "item": ITEM_A, "rev": 3,
                   "title": "Current projection", "status": "open"}
        with patch("mizu.kernel.queue_query.now", return_value=created):
            bridge = CONVERTER.inventory_plan(queue, current)
        expected_refs = {seed_id, transition_id, sealed_seed_id, sealed_transition_id,
                         seal_id, *(entry["id"] for entry in stale)}
        self.assertEqual(set(bridge["refs"]), expected_refs)
        queue.append("work", bridge["body"], "host", id=bridge["id"],
                     refs=bridge["refs"], now=created)
        with patch("mizu.kernel.queue_query.now", return_value=created):
            self.assertEqual(CONVERTER.inventory_plan(queue, current), bridge)
        args = item_query(ITEM_A, limit=1)
        other_args = item_query(ITEM_B, limit=1)
        with patch("mizu.kernel.queue_query.now", return_value=created):
            self.assertEqual(VIEW.project_query_pages(query_pages(ctx, args), ITEM_A, SCHEMA),
                             [current])
            queue.remove(stale[0]["id"], "operator", now=removed)
            self.assertEqual(VIEW.project_query_pages(query_pages(ctx, args), ITEM_A, SCHEMA),
                             [current])
            self.assertEqual(VIEW.project_query_pages(query_pages(ctx, other_args), ITEM_B, SCHEMA),
                             [other])
        queue.remove(bridge["id"], "operator", now=removed)

        with patch("mizu.kernel.queue_query.now", return_value=aged):
            for _ in range(4):
                pages = query_pages_after_retention(ctx, args)
            self.assertTrue(any(
                row["id"] == bridge["id"] and row["removed"] is True
                for _, page in pages for row in page["rows"]))
            with self.assertRaisesRegex(VIEW.ConversionError, "removed, null"):
                VIEW.project_query_pages(pages, ITEM_A, SCHEMA)
            self.assertEqual(VIEW.project_query_pages(query_pages(ctx, other_args), ITEM_B, SCHEMA),
                             [other])

        for identifier in (seal_id, sealed_transition_id, sealed_seed_id,
                           transition_id, seed_id):
            queue.remove(identifier, "operator", now=aged)
        original_batch = QueueStore._batch
        stale_restarts = []
        with patch.object(QueueStore, "_batch", new=staticmethod(
                lambda directory, budget: list(reversed(original_batch(directory, budget))))):
            with patch("mizu.kernel.queue_query.now", return_value=v2_retirement):
                for _ in range(4):
                    pages = query_pages_after_retention(ctx, args, restarts=stale_restarts)
            self.assertTrue(stale_restarts)
            self.assertTrue(any(
                row["id"] == bridge["id"] and row["removed"] is True
                for _, page in pages for row in page["rows"]))
            with self.assertRaisesRegex(VIEW.ConversionError, "removed, null"):
                VIEW.project_query_pages(pages, ITEM_A, SCHEMA)
            self.assertEqual(VIEW.project_query_pages(query_pages(ctx, other_args), ITEM_B, SCHEMA),
                             [other])

        queue.remove(stale[1]["id"], "operator", now=v2_retirement)
        with patch("mizu.kernel.queue_query.now", return_value=final):
            for _ in range(8):
                pages = query_pages_after_retention(ctx, args)
                if not any(page["rows"] for _, page in pages):
                    break
            self.assertFalse(any(page["rows"] for _, page in pages))
            self.assertEqual(VIEW.project_query_pages(pages, ITEM_A, SCHEMA), [])
            self.assertEqual(VIEW.project_query_pages(query_pages(ctx, other_args), ITEM_B, SCHEMA),
                             [other])
        retired_ids = {bridge["id"], seed_id, transition_id, sealed_seed_id,
                       sealed_transition_id, seal_id, *(entry["id"] for entry in stale)}
        self.assertTrue(all(queue._id_pointer(identifier) is None for identifier in retired_ids))

    def test_preexisting_v2_projection_gets_a_bridge_before_retirement(self):
        queue = self.project.kernel_queues
        queue.queues["work"] = replace(queue.queues["work"], operation_retain_days=1)
        ctx = self.context("worker")
        item = "wi_" + "c" * 32
        created = "2035-02-01T00:00:00+00:00"
        removed = "2035-02-01T00:00:01+00:00"
        aged = "2035-02-03T00:00:00+00:00"
        retired = "2035-02-05T00:00:00+00:00"
        final = "2035-02-08T00:00:00+00:00"

        older = {"kind": "item", "item": item, "rev": 1,
                 "title": "Older source view", "status": "open"}
        older_id = CONVERTER.legacy_chain_message_id(item, 1, "item")
        queue.append("work", older, "host", id=older_id, refs=[], now=created)
        current = {"kind": "item", "item": item, "rev": 2,
                   "title": "Existing v2 projection", "status": "doing"}
        old_id = CONVERTER.inventory_id(current, [])
        old = queue.append("work", current, "host", id=old_id, refs=[], now=created)
        self.assertEqual(old["refs"], [])
        self.assertNotIn(older_id, old["refs"])
        other = {"kind": "item", "item": ITEM_B, "rev": 1,
                 "title": "Unrelated", "status": "open"}
        other_id = CONVERTER.inventory_id(other, [])
        queue.append("work", other, "host", id=other_id, refs=[], now=created)

        args = item_query(item, limit=1)
        other_args = item_query(ITEM_B, limit=1)
        with patch("mizu.kernel.queue_query.now", return_value=created):
            self.assertEqual(VIEW.project_query_pages(query_pages(ctx, args), item, SCHEMA),
                             [current])
            self.assertEqual(CONVERTER.inventory_version(current, old_id, old["refs"]), 2)
            bridge = CONVERTER.inventory_plan(queue, current)
        self.assertNotEqual(bridge["id"], old_id)
        self.assertEqual(set(bridge["refs"]), {old_id, older_id})
        queue.append("work", bridge["body"], "host", id=bridge["id"],
                     refs=bridge["refs"], now=created)

        with patch("mizu.kernel.queue_query.now", return_value=created):
            queue.remove(old_id, "operator", now=removed)
            self.assertEqual(VIEW.project_query_pages(query_pages(ctx, args), item, SCHEMA),
                             [current])
            queue.remove(older_id, "operator", now=removed)
            self.assertEqual(VIEW.project_query_pages(query_pages(ctx, args), item, SCHEMA),
                             [current])
            self.assertEqual(VIEW.project_query_pages(query_pages(ctx, other_args), ITEM_B, SCHEMA),
                             [other])

        with patch("mizu.kernel.queue_query.now", return_value=aged):
            pages = query_pages(ctx, args)
            self.assertEqual(VIEW.project_query_pages(pages, item, SCHEMA), [current])
            visible_tombstones = {row["id"] for _, page in pages for row in page["rows"]
                                  if row["removed"] is True}
            self.assertTrue({old_id, older_id} <= visible_tombstones)
            self.assertEqual(VIEW.project_query_pages(query_pages(ctx, other_args), ITEM_B, SCHEMA),
                             [other])

        queue.remove(bridge["id"], "operator", now=retired)
        with patch("mizu.kernel.queue_query.now", return_value=final):
            for _ in range(8):
                pages = query_pages(ctx, args)
                if not any(page["rows"] for _, page in pages):
                    break
            self.assertFalse(any(page["rows"] for _, page in pages))
            self.assertEqual(VIEW.project_query_pages(pages, item, SCHEMA), [])
            self.assertEqual(VIEW.project_query_pages(query_pages(ctx, other_args), ITEM_B, SCHEMA),
                             [other])
        self.assertTrue(all(queue._id_pointer(identifier) is None
                            for identifier in (bridge["id"], old_id, older_id)))

    def test_fact_traversal_cannot_hide_disconnected_work_from_full_replay(self):
        queue = self.project.kernel_queues
        item = "wi_" + "d" * 32
        seed = queue.append("work", {"kind": "item", "item": item, "rev": 1,
                                      "title": "Native thread", "status": "open"},
                            "role:worker")
        transition = queue.append(
            "work", {"kind": "transition", "item": item, "rev": 2,
                    "title": "Native thread", "status": "blocked",
                    "holder": "role:worker"},
            "role:worker", refs=[seed["id"]])
        wait = queue.append(
            "work", {"kind": "wait", "item": item, "rev": 2,
                    "title": "Native thread", "status": "blocked",
                    "body": '{"kind": "code_change"}'},
            "role:worker", refs=[transition["id"]])
        notice = queue.append("notices", {"body": "Reevaluate native thread"}, "operator",
                              refs=[seed["id"]])
        incoming = queue.refs(seed["id"], "to", "role:worker", limit=512)["messages"]
        self.assertIn(notice["id"], [message["id"] for message in incoming])

        pending, reachable = [seed["id"]], {}
        while pending:
            target = pending.pop()
            cursor = None
            while True:
                page = queue.refs(target, "to", "role:worker", cursor=cursor, limit=1)
                for message in page["messages"]:
                    if (message["queue"] != "work" or message["body"].get("item") != item
                            or message["id"] in reachable):
                        continue
                    reachable[message["id"]] = message
                    pending.append(message["id"])
                if not page["more"]:
                    break
                cursor = page["next"]

        projection = VIEW.project([seed, transition, wait], SCHEMA)[0]
        self.assertEqual(projection["wait"], {"kind": "code_change"})
        self.assertEqual(reachable[wait["id"]]["body"], wait["body"])

        disconnected = queue.append(
            "work", {"kind": "wait", "item": item, "rev": 2,
                    "title": "Native thread", "status": "blocked",
                    "body": '{"kind": "code_change"}'},
            "role:worker")
        self.assertNotIn(disconnected["id"], reachable)
        with self.assertRaisesRegex(VIEW.ConversionError,
                                    "native work event refs do not follow"):
            VIEW.project([seed, transition, wait, disconnected], SCHEMA)
        pages = query_pages(self.context("worker"), item_query(item, limit=1))
        self.assertEqual(pages[0][1]["rows"][0]["id"], disconnected["id"])
        with self.assertRaisesRegex(VIEW.ConversionError, "native work event refs do not follow"):
            VIEW.project_query_pages(pages, item, SCHEMA)
        full_replay = self.view()
        self.assertNotEqual(full_replay.returncode, 0)
        self.assertIn("native work event refs do not follow", full_replay.stderr)

    def test_chain_seal_digests_use_shared_validator(self):
        malformed_manifest = {
            "version": 1, "count": 1, "last": "a" * 32, "digest": "A" * 64,
        }
        with self.assertRaisesRegex(VIEW.ConversionError,
                                   "malformed chain-seal manifest values"):
            VIEW.checked_seal({}, {"body": canonical(malformed_manifest).decode("utf-8")})

        malformed_reopen = {
            "version": 2, "count": 1, "last": "b" * 32,
            "digest": hashlib.sha256(b"manifest").hexdigest(),
            "reopens": [["c" * 32, 3, 2, "reviewer", "A" * 64]],
        }
        with self.assertRaisesRegex(VIEW.ConversionError,
                                   "malformed chain-seal reopen values"):
            VIEW.checked_seal({}, {"body": canonical(malformed_reopen).decode("utf-8")})

    def test_sealed_reopen_requires_and_preserves_challenge_manifest(self):
        reason = "Challenge 日本語"
        seed = row("item", ITEM_A, 1, 1, author="host", title="Title", status="open")
        done = row("transition", ITEM_A, 2, 2, author="host", title="Title",
                   status="done", reason="Completed")
        completion = row("completion", ITEM_A, 2, 3, author="host", title="Title",
                         status="done", reason="Completed", **proof_fields({}))
        reopen = row("transition", ITEM_A, 3, 4, author="host", title="Title",
                      status="open", reason=reason)
        events = [seed, done, completion, reopen]
        previous = None
        for event in events:
            body = event["body"]
            event["id"] = CONVERTER.chain_message_id(ITEM_A, body["rev"], body["kind"])
            event["refs"] = [] if previous is None else [previous]
            previous = event["id"]
        marker = {"challenged_rev": 2, "challenger": "reviewer",
                  "reason_digest": hashlib.sha256(canonical(reason)).hexdigest()}
        entries = [[reopen["id"], 3, 2, "reviewer", marker["reason_digest"]]]
        manifest = VIEW.chain_manifest(events, entries)
        seal = row("transition", ITEM_A, 3, 5, author="host", title="Title",
                   status="open", reason=VIEW.CHAIN_SEAL_REASON,
                   body=canonical(manifest).decode("utf-8").rstrip("\n"),
                   refs=[reopen["id"]])
        seal["id"] = VIEW.chain_seal_id(ITEM_A, manifest["count"], manifest["digest"])

        view = VIEW.project([*events, seal], SCHEMA)[0]
        self.assertEqual(view["status"], "open")
        self.assertEqual(view["reason"], reason)
        self.assertEqual(view["reopen"], marker)

        old_manifest = VIEW.chain_manifest(events)
        old_seal = row("transition", ITEM_A, 3, 5, author="host", title="Title",
                       status="open", reason=VIEW.CHAIN_SEAL_REASON,
                       body=canonical(old_manifest).decode("utf-8").rstrip("\n"),
                       refs=[reopen["id"]])
        old_seal["id"] = VIEW.chain_seal_id(
            ITEM_A, old_manifest["count"], old_manifest["digest"])
        with self.assertRaisesRegex(VIEW.ConversionError, "completion reopen"):
            VIEW.project([*events, old_seal], SCHEMA)

    def test_live_reopen_uses_authenticated_worker_and_refuses_other_authors(self):
        reason = "Review the result"
        seed = row("item", ITEM_A, 1, 1, author="role:worker", status="open")
        done = row("transition", ITEM_A, 2, 2, author="role:worker", status="done")
        completion = row("completion", ITEM_A, 2, 3, author="role:worker", status="done",
                         **proof_fields({}))
        reopen = row("transition", ITEM_A, 3, 4, author="role:worker", status="open",
                      reason=reason)
        view = VIEW.project([seed, done, completion, reopen], SCHEMA)[0]
        self.assertEqual(view["reopen"], {
            "challenged_rev": 2, "challenger": "worker",
            "reason_digest": hashlib.sha256(canonical(reason)).hexdigest()})
        self.assertNotIn("holder", view)
        self.assertNotIn("snapshot", view)
        self.assertNotIn("proof", view)
        self.assertNotIn("proof_bundle", view)
        self.assertIn("proof", completion["body"])

        invalid_fields = (
            ({"holder": "role:worker"}, "completion reopen retains holder or snapshot state"),
            ({"snapshot": "a" * 64}, "completion reopen retains holder or snapshot state"),
            ({"proof": "a" * 64}, "work transition carries completion proof fields"),
            ({"proof_bundle": "{}"}, "work transition carries completion proof fields"),
        )
        for fields, error in invalid_fields:
            with self.subTest(fields=tuple(fields)):
                retained = {**reopen, "body": {**reopen["body"], **fields}}
                with self.assertRaisesRegex(VIEW.ConversionError, error):
                    VIEW.project([seed, done, completion, retained], SCHEMA)

        unauthorized = [seed, done, completion, {**reopen, "author": "role:reviewer"}]
        with self.assertRaisesRegex(VIEW.ConversionError, "author does not match"):
            VIEW.project(unauthorized, SCHEMA)

        unproved = row("completion", ITEM_A, 2, 3, author="role:worker", status="done")
        with self.assertRaisesRegex(VIEW.ConversionError, "no digest-bound proof bundle"):
            VIEW.project([seed, done, unproved, reopen], SCHEMA)

        terminal = {**reopen, "body": {**reopen["body"], "status": "dropped"}}
        with self.assertRaisesRegex(VIEW.ConversionError, "completed work requires"):
            VIEW.project([seed, done, completion, terminal], SCHEMA)
        nul_reason = {**reopen, "body": {**reopen["body"], "reason": "Challenge\x00"}}
        with self.assertRaisesRegex(VIEW.ConversionError, "reopen reason is invalid"):
            VIEW.project([seed, done, completion, nul_reason], SCHEMA)

        high_chain = [row("item", ITEM_A, 1, 1, author="role:worker", status="open")]
        for rev in range(2, VIEW.MAX_REOPEN_REV + 2):
            status = "done" if rev == VIEW.MAX_REOPEN_REV + 1 else "doing"
            fields = {"holder": "role:worker"} if status == "doing" else {}
            if status == "done":
                fields["smoke_refs"] = high_chain[-1]["body"]["smoke_refs"]
            elif rev > 2:
                fields["smoke_refs"] = [("a" if rev % 2 else "b") * 32]
            high_chain.append(row("transition", ITEM_A, rev, rev,
                                  author="role:worker", status=status, **fields))
        high_chain.append(row("completion", ITEM_A, VIEW.MAX_REOPEN_REV + 1,
                              VIEW.MAX_REOPEN_REV + 2, author="role:worker", status="done",
                              **proof_fields({})))
        high_chain.append(row("transition", ITEM_A, VIEW.MAX_REOPEN_REV + 2,
                              VIEW.MAX_REOPEN_REV + 3, author="role:worker", status="open",
                              reason=reason, smoke_refs=fields["smoke_refs"]))
        with self.assertRaisesRegex(VIEW.ConversionError, "revision headroom"):
            VIEW.project(high_chain, SCHEMA)

    def test_replay_rejects_mutation_of_immutable_seed_fields(self):
        origin = canonical("source-message").decode("utf-8")
        description = "Original description"

        def seed(item=ITEM_A, *, with_description=True):
            fields = {"origin": origin}
            if with_description:
                fields["body"] = description
            return row("item", item, 1, 1, **fields)

        invalid_cases = [
            ("transition title", [seed(), row("transition", ITEM_A, 2, 2,
                                               status="doing", title="Renamed",
                                               body=description)], "immutable title"),
            ("transition origin", [seed(), row("transition", ITEM_A, 2, 2,
                                                status="doing", origin=canonical("other").decode(),
                                                body=description)], "immutable origin"),
            ("transition description", [seed(), row("transition", ITEM_A, 2, 2,
                                                     status="doing", body="Changed")],
             "immutable description"),
            ("transition removes description", [seed(), row("transition", ITEM_A, 2, 2,
                                                              status="doing")],
             "immutable description"),
            ("completion title", [seed(), row("completion", ITEM_A, 1, 2,
                                               status="done", title="Renamed",
                                               body=description, **proof_fields({}))],
             "immutable title"),
            ("completion origin", [seed(), row("completion", ITEM_A, 1, 2,
                                                status="done", origin=canonical("other").decode(),
                                                body=description, **proof_fields({}))],
             "immutable origin"),
            ("completion description", [seed(), row("completion", ITEM_A, 1, 2,
                                                     status="done", body="Changed",
                                                     **proof_fields({}))],
             "immutable description"),
        ]
        for name, events, expected in invalid_cases:
            with self.subTest(name=name), self.assertRaisesRegex(VIEW.ConversionError, expected):
                VIEW.project(events, SCHEMA)

        no_description = seed(ITEM_B, with_description=False)
        added_description = row("transition", ITEM_B, 2, 2, status="doing", body=description)
        with self.assertRaisesRegex(VIEW.ConversionError, "immutable description"):
            VIEW.project([no_description, added_description], SCHEMA)

        transition = row("transition", ITEM_A, 2, 2, status="doing", body=description)
        wait = row("wait", ITEM_A, 2, 3, status="doing", body='{"kind":"code_change"}')
        done = row("transition", ITEM_A, 3, 4, status="done", body=description)
        completion = row("completion", ITEM_A, 3, 5, status="done", body=description,
                         **proof_fields({}))
        view = VIEW.project([seed(), transition, wait, done, completion], SCHEMA)[0]
        self.assertEqual(view["title"], "Title")
        self.assertEqual(view["origin"], origin)
        self.assertEqual(view["body"], description)

    def test_live_worker_can_revise_content_between_nonterminal_states(self):
        events = [
            row("item", ITEM_A, 1, 1, author="role:worker", title="Initial",
                body="Initial description"),
            row("transition", ITEM_A, 2, 2, author="role:worker", status="doing",
                holder="role:worker", title="Revised", body="Revised description"),
            row("transition", ITEM_A, 3, 3, author="role:worker", status="doing",
                holder="role:worker", title="Final"),
        ]
        view = VIEW.project(events, SCHEMA)[0]
        self.assertEqual(view["title"], "Final")
        self.assertNotIn("body", view)  # an optional description can be cleared

        closed = events + [
            row("transition", ITEM_A, 4, 4, author="role:worker", status="dropped",
                title="Final", reason="No longer needed"),
        ]
        closed_view = VIEW.project(closed, SCHEMA)[0]
        self.assertEqual((closed_view["status"], closed_view["title"]), ("dropped", "Final"))
        self.assertNotIn("body", closed_view)

        added = [
            row("item", ITEM_B, 1, 1, author="role:worker", title="No description"),
            row("transition", ITEM_B, 2, 2, author="role:worker", status="doing",
                holder="role:worker", body="Added description"),
        ]
        self.assertEqual(VIEW.project(added, SCHEMA)[0]["body"], "Added description")

    def test_content_revisions_remain_live_nonterminal_only(self):
        description = "Original description"
        cases = [
            ("worker origin", [
                row("item", ITEM_A, 1, 1, author="role:worker", title="Original",
                    origin=canonical("old-origin").decode(), body=description),
                row("transition", ITEM_A, 2, 2, author="role:worker", status="doing",
                    holder="role:worker", title="Revised", origin=canonical("new-origin").decode(),
                    body="Revised description")], "immutable origin"),
            ("terminal worker title", [
                row("item", ITEM_A, 1, 1, author="role:worker", title="Original",
                    body=description),
                row("transition", ITEM_A, 2, 2, author="role:worker", status="dropped",
                    title="Changed", body=description, reason="No longer needed")],
             "immutable title"),
            ("terminal worker description", [
                row("item", ITEM_A, 1, 1, author="role:worker", title="Original",
                    body=description),
                row("transition", ITEM_A, 2, 2, author="role:worker", status="dropped",
                    title="Original", body="Changed", reason="No longer needed")],
             "immutable description"),
            ("completion title", [
                row("item", ITEM_A, 1, 1, title="Original", body=description),
                row("transition", ITEM_A, 2, 2, status="dropped",
                    title="Original", body=description, reason="No longer needed"),
                row("completion", ITEM_A, 2, 3, status="dropped",
                    title="Changed", body=description, reason="No longer needed")],
             "immutable title"),
        ]
        for name, events, expected in cases:
            with self.subTest(name=name), self.assertRaisesRegex(VIEW.ConversionError, expected):
                VIEW.project(events, SCHEMA)

    def test_origin_requires_canonical_bounded_source_value(self):
        good_string = canonical("source message").decode("utf-8")
        good_object = canonical({"message": "a" * 32}).decode("utf-8")
        for item, origin in ((ITEM_A, good_string), (ITEM_B, good_object)):
            with self.subTest(origin=origin[:20]):
                view = VIEW.project([row("item", item, 1, 1, origin=origin)], SCHEMA)[0]
                self.assertEqual(view["origin"], origin)

        invalid = [
            ("raw text", "source message", "not canonical JSON"),
            ("noncanonical JSON", '"source message"', "not canonical JSON"),
            ("null", canonical(None).decode("utf-8"), "not canonical JSON"),
            ("array", canonical(["source"]).decode("utf-8"), "malformed"),
            ("oversized string", canonical("x" * 513).decode("utf-8"), "malformed"),
            ("oversized object", canonical({"x": "y" * 510}).decode("utf-8"), "malformed"),
        ]
        for name, origin, expected in invalid:
            with self.subTest(name=name), self.assertRaisesRegex(VIEW.ConversionError, expected):
                VIEW.project([row("item", ITEM_A, 1, 1, origin=origin)], SCHEMA)

    def test_open_noop_transition_refused_and_meaningful_changes_preserved(self):
        seed = row("item", ITEM_A, 1, 1, author="role:worker", status="open")
        no_op = row("transition", ITEM_A, 2, 2, author="role:worker", status="open",
                    reason="Audit-only revision")
        with self.assertRaisesRegex(VIEW.ConversionError,
                                    "same-status work transition has no effective state change"):
            VIEW.project([seed, no_op], SCHEMA)

        blocked_seed = row("item", ITEM_C, 1, 1, author="role:worker", status="open")
        blocked = row("transition", ITEM_C, 2, 2, author="role:worker", status="blocked",
                      holder="role:worker")
        blocked_wait = row("wait", ITEM_C, 2, 3, author="role:worker", status="blocked",
                           body='{"kind":"deadline","at":"2035-01-01T00:00:00+00:00"}')
        blocked_no_op = row("transition", ITEM_C, 3, 4, author="role:worker",
                            status="blocked", holder="role:worker")
        with self.assertRaisesRegex(VIEW.ConversionError,
                                    "same-status work transition has no effective state change"):
            VIEW.project([blocked_seed, blocked, blocked_wait, blocked_no_op], SCHEMA)

        blocked_replacement_seed = row("item", ITEM_B, 1, 1,
                                       author="role:worker", status="open")
        blocked_first = row("transition", ITEM_B, 2, 2, author="role:worker",
                            status="blocked", holder="role:worker")
        first_wait = row("wait", ITEM_B, 2, 3, author="role:worker", status="blocked",
                         body='{"kind":"deadline","at":"2035-01-01T00:00:00+00:00"}')
        blocked_second = row("transition", ITEM_B, 3, 4, author="role:worker",
                             status="blocked", holder="role:worker")
        second_wait = row("wait", ITEM_B, 3, 5, author="role:worker", status="blocked",
                          body='{"kind":"deadline","at":"2036-01-01T00:00:00+00:00"}')
        replaced, = VIEW.project([blocked_replacement_seed, blocked_first, first_wait,
                                  blocked_second, second_wait], SCHEMA)
        self.assertEqual(replaced["wait"]["at"], "2036-01-01T00:00:00+00:00")
        with self.assertRaisesRegex(VIEW.ConversionError,
                                    "same-status work transition has no effective state change"):
            VIEW.project([blocked_replacement_seed, blocked_first, first_wait,
                          blocked_second], SCHEMA)
        same_wait = row("wait", ITEM_B, 3, 5, author="role:worker", status="blocked",
                        body='{"kind":"deadline","at":"2035-01-01T00:00:00+00:00"}')
        with self.assertRaisesRegex(VIEW.ConversionError,
                                    "same-status work transition has no effective state change"):
            VIEW.project([blocked_replacement_seed, blocked_first, first_wait,
                          blocked_second, same_wait], SCHEMA)

        revised_scope = row("transition", ITEM_A, 2, 2, author="role:worker", status="open",
                            scope="Revised scope", reason="Update the accepted scope")
        self.assertEqual(VIEW.project([seed, revised_scope], SCHEMA)[0]["scope"],
                         "Revised scope")

        revised_content = row("transition", ITEM_A, 2, 2, author="role:worker", status="open",
                              title="Updated title", body="Updated description")
        content = VIEW.project([seed, revised_content], SCHEMA)[0]
        self.assertEqual((content["title"], content["body"]),
                         ("Updated title", "Updated description"))

        revised_refs = row("transition", ITEM_A, 2, 2, author="role:worker", status="open",
                           smoke_refs=["a" * 32])
        self.assertEqual(VIEW.project([seed, revised_refs], SCHEMA)[0]["smoke_refs"],
                         ["a" * 32])

        held_seed = row("item", ITEM_B, 1, 1, holder="role:worker", status="open")
        released = row("transition", ITEM_B, 2, 2, status="open")
        self.assertNotIn("holder", VIEW.project([held_seed, released], SCHEMA)[0])

        doing_seed = row("item", ITEM_C, 1, 1, author="role:worker", status="open")
        doing = row("transition", ITEM_C, 2, 2, author="role:worker", status="doing",
                    holder="role:worker")
        wait = row("wait", ITEM_C, 2, 3, author="role:worker", status="doing",
                   body='{"kind":"deadline","at":"2035-01-01T00:00:00+00:00"}')
        renewed = row("transition", ITEM_C, 3, 4, author="role:worker", status="doing",
                      holder="role:worker")
        updated = VIEW.project([doing_seed, doing, wait, renewed], SCHEMA)[0]
        self.assertEqual(updated["rev"], 3)
        self.assertNotIn("wait", updated)

    def test_scope_replay_matches_source_transition_rules(self):
        old_scope, new_scope = "Accepted scope", "Revised scope"

        def seed(scope=None):
            return row("item", ITEM_A, 1, 1,
                       **({} if scope is None else {"scope": scope}))
        invalid_cases = [
            ("clears existing scope", [seed(old_scope),
                                       row("transition", ITEM_A, 2, 2, status="doing")],
             "clears accepted scope"),
            ("changes scope without reason", [seed(old_scope),
                                               row("transition", ITEM_A, 2, 2, status="doing",
                                                   scope=new_scope)],
             "scope change requires a nonempty reason"),
            ("done changes scope", [seed(old_scope),
                                    row("transition", ITEM_A, 2, 2, status="done",
                                        scope=new_scope, reason="Revise scope")],
             "done transition or reopen cannot change accepted scope"),
            ("wait changes scope", [seed(old_scope),
                                    row("transition", ITEM_A, 2, 2, status="blocked",
                                        scope=old_scope),
                                    row("wait", ITEM_A, 2, 3, status="blocked",
                                        scope=new_scope,
                                        body='{"kind":"deadline",'
                                             '"at":"2035-01-01T00:00:00+00:00"}')],
             "work wait changes accepted scope"),
            ("completion changes scope", [seed(old_scope),
                                          row("completion", ITEM_A, 1, 2, status="done",
                                              scope=new_scope, **proof_fields({}))],
             "work completion changes accepted scope"),
        ]
        for name, events, expected in invalid_cases:
            with self.subTest(name=name), self.assertRaisesRegex(VIEW.ConversionError, expected):
                VIEW.project(events, SCHEMA)

        completed = row("transition", ITEM_A, 2, 2, status="done", scope=old_scope)
        completion = row("completion", ITEM_A, 2, 3, status="done", scope=old_scope,
                         **proof_fields({}))
        reopen = row("transition", ITEM_A, 3, 4, status="open", scope=new_scope,
                     reason="Reopen with changed scope")
        with self.assertRaisesRegex(VIEW.ConversionError,
                                    "done transition or reopen cannot change accepted scope"):
            VIEW.project([seed(old_scope), completed, completion, reopen], SCHEMA)

        changed = row("transition", ITEM_A, 2, 2, status="doing", scope=new_scope,
                      reason="Replace the accepted scope")
        view = VIEW.project([seed(old_scope), changed], SCHEMA)[0]
        self.assertEqual(view["scope"], new_scope)

        dropped = row("transition", ITEM_A, 2, 2, status="dropped", scope=new_scope,
                      reason="Close under the revised scope")
        dropped_completion = row("completion", ITEM_A, 2, 3, status="dropped",
                                 scope=new_scope, **proof_fields({}))
        view = VIEW.project([seed(old_scope), dropped, dropped_completion], SCHEMA)[0]
        self.assertEqual((view["status"], view["scope"]), ("dropped", new_scope))

        blocked = row("transition", ITEM_A, 2, 2, status="blocked", scope=old_scope)
        wait = row("wait", ITEM_A, 2, 3, status="blocked",
                   body='{"kind":"deadline","at":"2035-01-01T00:00:00+00:00"}')
        view = VIEW.project([seed(old_scope), blocked, wait], SCHEMA)[0]
        self.assertEqual(view["scope"], old_scope)

    def test_live_worker_revises_scope_before_dropped_closure(self):
        old_scope, new_scope = "Accepted scope", "Revised scope"
        for initial_scope, closing_scope in ((old_scope, new_scope), (None, new_scope)):
            seed_fields = {} if initial_scope is None else {"scope": initial_scope}
            closing_fields = {} if closing_scope is None else {"scope": closing_scope}
            events = [
                row("item", ITEM_A, 1, 1, author="role:worker", title="Title",
                    **seed_fields),
                row("transition", ITEM_A, 2, 2, author="role:worker", status="dropped",
                    title="Title", reason="No longer needed", **closing_fields),
            ]
            with self.subTest(initial_scope=initial_scope), self.assertRaisesRegex(
                    VIEW.ConversionError, "worker dropped transition changes accepted scope"):
                VIEW.project(events, SCHEMA)

        events = [
            row("item", ITEM_A, 1, 1, author="role:worker", title="Title", scope=old_scope),
            row("transition", ITEM_A, 2, 2, author="role:worker", status="doing",
                holder="role:worker", title="Title", scope=new_scope,
                reason="Revise scope while active"),
            row("transition", ITEM_A, 3, 3, author="role:worker", status="dropped",
                title="Title", scope=new_scope, reason="No longer needed"),
        ]
        view = VIEW.project(events, SCHEMA)[0]
        self.assertEqual((view["status"], view["scope"]), ("dropped", new_scope))

    def test_first_scope_at_done_is_for_authenticated_archives_only(self):
        scope = "Original scope"
        legacy_bundle = {"verification": {"passed": True, "code_digest": "a" * 64},
                         "delivered_tree": "a" * 64}
        delivery_bundle = {**legacy_bundle, "delivery_schema": 1}
        seed = row("item", ITEM_A, 1, 1, author="role:worker")
        done = row("transition", ITEM_A, 2, 2, author="role:worker", status="done",
                   scope=scope, reason=scope)

        def completion(bundle, *, rev=2, seq=3):
            return row("completion", ITEM_A, rev, seq, author="role:worker", status="done",
                       scope=scope, reason=scope, **proof_fields(bundle))

        for bundle in (legacy_bundle, delivery_bundle):
            with self.subTest(delivery_schema=bundle.get("delivery_schema")), self.assertRaisesRegex(
                    VIEW.ConversionError, "first scope at done requires an authenticated host transition"):
                VIEW.project([seed, done, completion(bundle)], SCHEMA)

        scoped = row("transition", ITEM_A, 2, 2, author="role:worker", status="doing",
                     scope=scope, reason=scope, holder="role:worker")
        later_done = row("transition", ITEM_A, 3, 3, author="role:worker", status="done",
                         scope=scope, reason=scope)
        view = VIEW.project([seed, scoped, later_done, completion(delivery_bundle, rev=3, seq=4)],
                            SCHEMA)[0]
        self.assertEqual((view["status"], view["scope"]), ("done", scope))

        def archive(bundle):
            events, refs = [], []
            for event in (seed, done, completion(bundle)):
                body = event["body"]
                identifier = CONVERTER.legacy_chain_message_id(ITEM_A, body["rev"], body["kind"])
                events.append({**event, "author": "host", "id": identifier, "refs": refs})
                refs = [identifier]
            return events

        legacy = archive(legacy_bundle)
        view = VIEW.project(legacy, SCHEMA)[0]
        self.assertEqual((view["status"], view["scope"]), ("done", scope))
        with self.assertRaisesRegex(VIEW.ConversionError,
                                    "delivery-schema completion cannot introduce accepted scope"):
            VIEW.project(archive(delivery_bundle), SCHEMA)
        with self.assertRaisesRegex(VIEW.ConversionError,
                                    "legacy done scope introduction requires completion metadata"):
            VIEW.project(legacy[:-1], SCHEMA)
        for index, kind in ((1, "transition"), (2, "completion")):
            without_author = [dict(event) for event in legacy]
            del without_author[index]["author"]
            with self.subTest(missing_author=kind), self.assertRaisesRegex(
                    VIEW.ConversionError, f"first scope at done requires an authenticated host {kind}"):
                VIEW.project(without_author, SCHEMA)

    def test_scope_replay_enforces_source_value_bounds(self):
        for name, scope in (("blank", ""), ("whitespace", "  "), ("nul", "bad\x00scope"),
                            ("too long", "x" * 4001), ("invalid utf8", "\ud800")):
            with self.subTest(name=name), self.assertRaisesRegex(
                    VIEW.ConversionError, "work-item scope is malformed"):
                VIEW.project([row("item", ITEM_A, 1, 1, scope=scope)], SCHEMA)

    def test_dropped_work_is_terminal_except_for_done_correction(self):
        seed = row("item", ITEM_A, 1, 1, author="role:worker", status="open")
        dropped = row("transition", ITEM_A, 2, 2, author="role:worker", status="dropped",
                      reason="Superseded")
        invalid = row("transition", ITEM_A, 3, 3, author="role:worker", status="open")
        with self.assertRaisesRegex(
                VIEW.ConversionError, "dropped work can only be corrected to done"):
            VIEW.project([seed, dropped, invalid], SCHEMA)

        corrected = row("transition", ITEM_A, 3, 3, author="role:worker", status="done",
                        reason="Correct the disposition")
        correction_proof = row("completion", ITEM_A, 3, 4, author="role:worker",
                               status="done", **proof_fields({}))
        view = VIEW.project([seed, dropped, corrected, correction_proof], SCHEMA)[0]
        self.assertEqual(view["status"], "done")
        self.assertEqual(view["reason"], "Correct the disposition")

    def test_declared_revision_bound_rejects_unrepresentable_queue_event(self):
        seed = row("item", ITEM_A, 1, 1, author="role:worker", status="open")
        beyond_limit = row("transition", ITEM_A, 257, 2, author="role:worker", status="doing")
        with self.assertRaisesRegex(
                VIEW.ConversionError, "rev is outside its declared integer bound"):
            VIEW.project([seed, beyond_limit], SCHEMA)

    def test_projection_prefers_sealed_v2_chain_and_checks_direct_predecessor_refs(self):
        legacy = row("item", ITEM_A, 1, 1, body="old projection")
        legacy["id"] = CONVERTER.legacy_inventory_id(ITEM_A, 1, "open")
        seed = row("item", ITEM_A, 1, 2, body="full description")
        seed["id"] = CONVERTER.chain_message_id(ITEM_A, 1, "item")
        transition = row("transition", ITEM_A, 2, 3, status="doing", body="full description")
        transition["id"] = CONVERTER.chain_message_id(ITEM_A, 2, "transition")
        transition["refs"] = [seed["id"]]
        manifest = VIEW.chain_manifest([seed, transition])
        seal_body = {"kind": "transition", "item": ITEM_A, "rev": 2,
                     "title": "Title", "status": "doing", "reason": "chain-seal-v1",
                     "body": VIEW.canonical(manifest).decode("utf-8").rstrip("\n")}
        seal = {"seq": 4, "id": VIEW.chain_seal_id(ITEM_A, manifest["count"],
                                                       manifest["digest"]),
                "body": seal_body, "refs": [transition["id"]], "queue": "work"}

        state = VIEW.project([legacy, seed, transition, seal], SCHEMA)
        self.assertEqual(len(state), 1)
        self.assertEqual(state[0]["rev"], 2)
        self.assertEqual(state[0]["status"], "doing")
        self.assertEqual(state[0]["body"], "full description")

        transition["refs"] = [legacy["id"]]
        with self.assertRaisesRegex(VIEW.ConversionError, "refs do not follow"):
            VIEW.project([legacy, seed, transition, seal], SCHEMA)

    def test_linked_live_transition_and_wait_extend_a_sealed_v2_chain(self):
        seed = row("item", ITEM_A, 1, 1, body="description")
        seed["id"] = CONVERTER.chain_message_id(ITEM_A, 1, "item")
        converted = row("transition", ITEM_A, 2, 2, status="doing", body="description")
        converted["id"] = CONVERTER.chain_message_id(ITEM_A, 2, "transition")
        converted["refs"] = [seed["id"]]
        manifest = VIEW.chain_manifest([seed, converted])
        seal = {"seq": 3, "id": VIEW.chain_seal_id(ITEM_A, manifest["count"],
                                                       manifest["digest"]),
                "body": {"kind": "transition", "item": ITEM_A, "rev": 2,
                         "title": "Title", "status": "doing", "reason": "chain-seal-v1",
                         "body": VIEW.canonical(manifest).decode("utf-8").rstrip("\n")},
                "refs": [converted["id"]], "queue": "work"}
        live_transition = row("transition", ITEM_A, 3, 4, status="blocked",
                              body="description")
        live_transition["refs"] = [converted["id"]]
        wait = {"kind": "deadline", "at": "2035-01-01T00:00:00+00:00"}
        live_wait = row("wait", ITEM_A, 3, 5, status="blocked",
                        body=json.dumps(wait, sort_keys=True, separators=(",", ":")))
        live_wait["refs"] = [live_transition["id"]]

        state = VIEW.project([seed, converted, seal, live_transition, live_wait], SCHEMA)
        self.assertEqual((state[0]["rev"], state[0]["status"], state[0]["body"]),
                         (3, "blocked", "description"))
        self.assertEqual(state[0]["wait"], wait)

    def test_live_forks_and_bad_predecessors_fail_closed(self):
        seed = row("item", ITEM_A, 1, 1, body="description")
        seed["id"] = CONVERTER.chain_message_id(ITEM_A, 1, "item")
        converted = row("transition", ITEM_A, 2, 2, status="doing", body="description")
        converted["id"] = CONVERTER.chain_message_id(ITEM_A, 2, "transition")
        converted["refs"] = [seed["id"]]
        manifest = VIEW.chain_manifest([seed, converted])
        seal = {"seq": 3, "id": VIEW.chain_seal_id(ITEM_A, manifest["count"],
                                                       manifest["digest"]),
                "body": {"kind": "transition", "item": ITEM_A, "rev": 2,
                         "title": "Title", "status": "doing", "reason": "chain-seal-v1",
                         "body": VIEW.canonical(manifest).decode("utf-8").rstrip("\n")},
                "refs": [converted["id"]], "queue": "work"}
        first = row("transition", ITEM_A, 3, 4, status="doing", body="description")
        first["refs"] = [converted["id"]]
        fork = row("transition", ITEM_A, 3, 5, status="doing", body="description")
        fork["refs"] = [converted["id"]]
        with self.assertRaisesRegex(VIEW.ConversionError, "refs do not extend") as fork_error:
            VIEW.project([seed, converted, seal, first, fork], SCHEMA)
        self.assertIn(fork["id"], str(fork_error.exception))
        self.assertIn(f"seq {fork['seq']}", str(fork_error.exception))
        self.assertNotIn("description", str(fork_error.exception))

        first["refs"] = [seal["id"]]
        with self.assertRaisesRegex(VIEW.ConversionError, "refs do not extend") as link_error:
            VIEW.project([seed, converted, seal, first], SCHEMA)
        self.assertIn(first["id"], str(link_error.exception))
        self.assertIn(f"seq {first['seq']}", str(link_error.exception))

        first["refs"] = [converted["id"]]
        first["seq"] = 3
        seal_before = {**seal, "seq": 4}
        with self.assertRaisesRegex(VIEW.ConversionError, "precedes the sealed boundary"):
            VIEW.project([seed, converted, first, seal_before], SCHEMA)

    def test_unsealed_v2_prefix_keeps_the_complete_legacy_chain(self):
        seed_v1 = row("item", ITEM_A, 1, 1, body="old full description")
        seed_v1["id"] = CONVERTER.legacy_chain_message_id(ITEM_A, 1, "item")
        transition_v1 = row("transition", ITEM_A, 2, 2, title="Title",
                            status="doing", body="old full description")
        transition_v1["id"] = CONVERTER.legacy_chain_message_id(ITEM_A, 2, "transition")
        seed_v2 = row("item", ITEM_A, 1, 3, body="new full description")
        seed_v2["id"] = CONVERTER.chain_message_id(ITEM_A, 1, "item")

        state = VIEW.project([seed_v1, transition_v1, seed_v2], SCHEMA)
        self.assertEqual(len(state), 1)
        self.assertEqual((state[0]["rev"], state[0]["status"], state[0]["body"]),
                         (2, "doing", "old full description"))

        live = row("transition", ITEM_A, 2, 4, status="blocked", body="old full description")
        live["refs"] = [seed_v2["id"]]
        with self.assertRaisesRegex(VIEW.ConversionError, "require a complete sealed"):
            VIEW.project([seed_v1, transition_v1, seed_v2, live], SCHEMA)

    def test_incomplete_later_generation_keeps_the_last_sealed_v2_view(self):
        seed = row("item", ITEM_A, 1, 1, body="description")
        seed["id"] = CONVERTER.chain_message_id(ITEM_A, 1, "item")
        transition = row("transition", ITEM_A, 2, 2, status="doing", body="description")
        transition["id"] = CONVERTER.chain_message_id(ITEM_A, 2, "transition")
        transition["refs"] = [seed["id"]]
        manifest = VIEW.chain_manifest([seed, transition])
        seal = {"seq": 3, "id": VIEW.chain_seal_id(ITEM_A, manifest["count"],
                                                       manifest["digest"]),
                "body": {"kind": "transition", "item": ITEM_A, "rev": 2,
                         "title": "Title", "status": "doing", "reason": "chain-seal-v1",
                         "body": VIEW.canonical(manifest).decode("utf-8").rstrip("\n")},
                "refs": [transition["id"]], "queue": "work"}
        partial = row("transition", ITEM_A, 3, 4, status="blocked", body="description")
        partial["id"] = CONVERTER.chain_message_id(ITEM_A, 3, "transition")
        partial["refs"] = [transition["id"]]

        state = VIEW.project([seed, transition, seal, partial], SCHEMA)
        self.assertEqual((state[0]["rev"], state[0]["status"]), (2, "doing"))

    def test_unsealed_v2_prefix_without_older_view_fails_closed(self):
        seed = row("item", ITEM_A, 1, 1, body="partial")
        seed["id"] = CONVERTER.chain_message_id(ITEM_A, 1, "item")
        with self.assertRaisesRegex(VIEW.ConversionError, "no complete seal"):
            VIEW.project([seed], SCHEMA)

    def test_projection_is_deterministic_without_delivery_or_work_state_changes(self):
        item = self.make_item("view-again", "Again", "Again description")
        self.store.transition(item, expected_rev=1, status="doing", actor="worker")
        result = self.convert_chain(item)
        self.assertEqual(result.returncode, 0, result.stderr)
        queue = self.project.kernel_queues
        head = queue._stored_head("work")
        deliveries_before = [queue.delivered("work", seq, "operator")
                             for seq in range(1, head + 1)]
        work_state_before = self.seed_fingerprint()

        first = self.view()
        self.assertEqual(first.returncode, 0, first.stderr)
        deliveries_after_first = [queue.delivered("work", seq, "operator")
                                  for seq in range(1, head + 1)]
        again = self.view()
        self.assertEqual(again.returncode, 0, again.stderr)
        deliveries_after_again = [queue.delivered("work", seq, "operator")
                                  for seq in range(1, head + 1)]

        self.assertEqual(again.stdout, first.stdout)
        self.assertEqual(deliveries_after_first, deliveries_before)
        self.assertEqual(deliveries_after_again, deliveries_before)
        self.assertEqual(queue._stored_head("work"), head)
        self.assertEqual(self.seed_fingerprint(), work_state_before)
        values = json.loads(first.stdout)["items"]
        self.assertEqual(len(values), 1)
        self.assertEqual(values[0]["rev"], 2)


class ReplayRules(unittest.TestCase):
    def test_native_creation_time_comes_from_the_seed_row_only(self):
        seed = row("item", ITEM_A, 1, 1, author="role:worker")
        transition = {**row("transition", ITEM_A, 2, 2, status="doing",
                            author="role:worker", holder="role:worker"), "at": event_time(2)}
        legacy, = VIEW.project([seed, transition], SCHEMA)
        self.assertNotIn("created_at", legacy)
        stamp = "2035-01-01T09:00:00+09:00"
        timed = {**seed, "at": stamp}
        view, = VIEW.project([timed, transition], SCHEMA)
        self.assertEqual(view, {**legacy, "created_at": stamp})

        with self.assertRaisesRegex(VIEW.ConversionError, "created_at.*timestamp"):
            VIEW.project([{**seed, "at": "2035-01-01T00:00:00"}], SCHEMA)
        claimed = {**timed, "body": {**seed["body"], "created_at": stamp}}
        with self.assertRaisesRegex(VIEW.ConversionError, "created_at.*host-authored item"):
            VIEW.project([claimed], SCHEMA)
        for author in ("host", "role:worker"):
            with self.subTest(author=author), self.assertRaisesRegex(
                    VIEW.ConversionError, "created_at.*host-authored item"):
                changed = {**transition, "author": author,
                           "body": {**transition["body"], "created_at": event_time(2)}}
                VIEW.project([timed, changed], SCHEMA)

    def test_seal_binds_the_v5_creation_timestamp_and_older_chains_still_replay(self):
        for version, identifier in enumerate((CONVERTER.legacy_chain_message_id,
                                               CONVERTER.chain_message_id,
                                               CONVERTER.chain_message_id_v3,
                                               CONVERTER.chain_message_id_v4,
                                               CONVERTER.chain_message_id_v5), start=1):
            with self.subTest(version=version):
                seed = row("item", ITEM_A, 1, 1, author="host")
                seed.update(id=identifier(ITEM_A, 1, "item"), at=event_time(3))
                if version == 5:
                    seed["body"]["created_at"] = event_time(1)
                manifest = CONVERTER.chain_manifest([seed])
                seal = row("transition", ITEM_A, 1, 2, author="host", refs=[seed["id"]],
                           reason=CONVERTER.CHAIN_SEAL_REASON,
                           body=canonical(manifest).decode().rstrip("\n"))
                seal["id"] = CONVERTER.chain_seal_id(ITEM_A, manifest["count"], manifest["digest"])
                events = [seed] if version == 1 else [seed, seal]
                self.assertEqual(VIEW.project(events, SCHEMA), [seed["body"]])
                if version == 5:
                    for bad, error in ((None, "created_at.*timestamp"),
                                       (event_time(2), "chain-seal digest")):
                        with self.subTest(value=bad), self.assertRaisesRegex(VIEW.ConversionError, error):
                            tampered = {**seed, "body": {**seed["body"], "created_at": bad}}
                            VIEW.project([tampered, seal], SCHEMA)

    def test_live_holder_projection_matches_authenticated_source_actor(self):
        for status, holder in (("open", "role:worker"),
                               ("blocked", None)):
            with self.subTest(seed_status=status):
                seed = row("item", ITEM_A, 1, 1, author="role:worker",
                           status=status, holder=holder)
                with self.assertRaisesRegex(VIEW.ConversionError,
                                            "live work seed must start open and unheld"):
                    VIEW.project([seed], SCHEMA)

        seed = row("item", ITEM_A, 1, 1, author="role:worker", status="open")
        forged_doing = row("transition", ITEM_A, 2, 2, author="role:worker",
                           status="doing", holder="role:reviewer")
        with self.assertRaisesRegex(VIEW.ConversionError, "transition holder"):
            VIEW.project([seed, forged_doing], SCHEMA)

        doing = row("transition", ITEM_A, 2, 2, author="role:worker",
                    status="doing", holder="role:worker")
        forged_blocked = row("transition", ITEM_A, 3, 3, author="role:worker",
                             status="blocked", holder="role:reviewer")
        with self.assertRaisesRegex(VIEW.ConversionError, "transition holder"):
            VIEW.project([seed, doing, forged_blocked], SCHEMA)

        blocked = row("transition", ITEM_A, 3, 3, author="role:worker",
                      status="blocked", holder="role:worker")
        wait = row("wait", ITEM_A, 3, 4, author="role:worker", status="blocked",
                   body='{"kind":"code_change"}')
        forged_wait = {**wait, "body": {**wait["body"], "holder": "role:reviewer"}}
        with self.assertRaisesRegex(VIEW.ConversionError, "wait changes holder state"):
            VIEW.project([seed, doing, blocked, forged_wait], SCHEMA)

        released = row("transition", ITEM_A, 4, 5, author="role:worker", status="open")
        self.assertIsNone(VIEW.project([seed, doing, blocked, wait, released], SCHEMA)[0].get("holder"))

        done_seed = row("item", ITEM_B, 1, 1, author="role:worker", status="open")
        done = row("transition", ITEM_B, 2, 2, author="role:worker", status="done")
        forged_completion = row("completion", ITEM_B, 2, 3, author="role:worker",
                                status="done", holder="role:worker")
        with self.assertRaisesRegex(VIEW.ConversionError, "completion cannot claim a holder"):
            VIEW.project([done_seed, done, forged_completion], SCHEMA)

        # Archive conversion is a projection, not a live action; keep its holder.
        inventory = row("item", ITEM_B, 3, 1, author="host", status="doing",
                        holder="role:reviewer")
        inventory["id"] = CONVERTER.inventory_id(inventory["body"], inventory["refs"])
        self.assertEqual(VIEW.project([inventory], SCHEMA)[0]["holder"], "role:reviewer")

    def test_live_wait_resolution_is_bound_and_preserves_its_holder(self):
        wait_value = {"kind": "outside_fact", "source": "release feed",
                      "queue": "notices", "observation": "release is available"}
        wait_payload = json.dumps(wait_value, sort_keys=True, separators=(",", ":"))
        bundle = {"wait_rev": 2,
                  "wait_digest": hashlib.sha256(canonical(wait_value)).hexdigest(),
                  "evidence": {"queue": "notices", "message_id": "a" * 32}}

        def thread(proof=bundle, *, reason=VIEW.WAIT_RESOLUTION_REASON,
                   holder="role:worker", include_proof=True):
            seed = row("item", ITEM_A, 1, 1, author="role:worker", status="open")
            blocked = row("transition", ITEM_A, 2, 2, author="role:worker",
                          status="blocked", holder="role:worker")
            wait = row("wait", ITEM_A, 2, 3, author="role:worker", status="blocked",
                       body=wait_payload)
            fields = {"reason": reason, "holder": holder}
            if include_proof:
                fields.update(proof_fields(proof))
            refs = [wait["id"]]
            if reason == VIEW.WAIT_RESOLUTION_REASON:
                refs.append(bundle["evidence"]["message_id"])
            resolution = row("transition", ITEM_A, 3, 4, author="role:worker",
                             refs=refs, status="open", **fields)
            events = [seed, blocked, wait, resolution]
            for event in events:
                event["at"] = event_time(event["seq"])
            return events

        notice = {"queue": "notices", "id": "a" * 32, "author": "operator",
                  "at": event_time(1), "body": {"body": wait_value["observation"]}}
        state = VIEW.project(thread(), SCHEMA, message_lookup={notice["id"]: notice}.get)[0]
        self.assertEqual((state["status"], state["holder"], state["wait_resolution"]),
                         ("open", "role:worker", bundle))
        for name, bad, error in (
            ("wait revision", {**bundle, "wait_rev": 1}, "not bound"),
            ("wait digest", {**bundle, "wait_digest": "0" * 64}, "not bound"),
            ("empty evidence", {**bundle, "evidence": {}}, "not bound"),
            ("fact queue", {**bundle, "evidence": {"queue": "proposals",
                                                       "message_id": "a" * 32}},
             "outside-fact resolution"),
            ("fact id", {**bundle, "evidence": {"queue": "notices",
                                                    "message_id": "bad"}},
             "outside-fact resolution"),
        ):
            with self.subTest(name=name), self.assertRaisesRegex(VIEW.ConversionError, error):
                VIEW.project(thread(bad), SCHEMA)
        with self.assertRaisesRegex(VIEW.ConversionError, "proof bundle is missing"):
            VIEW.project(thread(include_proof=False), SCHEMA)
        with self.assertRaisesRegex(VIEW.ConversionError, "completion proof fields"):
            VIEW.project(thread(reason="Ordinary transition"), SCHEMA)
        with self.assertRaisesRegex(VIEW.ConversionError, "not bound"):
            VIEW.project(thread(holder=None), SCHEMA)
        with self.assertRaisesRegex(VIEW.ConversionError, "transition holder"):
            VIEW.project(thread(reason="Ordinary transition", include_proof=False), SCHEMA)
        foreign_holder = {"rev": 2, "status": "blocked", "holder": "role:reviewer",
                          "scope": None, "wait": wait_value}
        foreign_bundle = {**bundle, "evidence": {"queue": "notices",
                                                    "message_id": "a" * 32}}
        foreign_body = {"reason": VIEW.WAIT_RESOLUTION_REASON, "status": "open",
                        "holder": "role:reviewer", "scope": None,
                        **proof_fields(foreign_bundle)}
        with self.assertRaisesRegex(VIEW.ConversionError, "not authored by its holder"):
            VIEW.checked_wait_resolution(foreign_holder, {"author": "role:worker"},
                                         foreign_body)

    def test_terminal_receipt_results_resolve_only_their_bound_wait(self):
        for wait_kind, result_kind in (("ci", "ci"), ("publication_ci", "ci"),
                                       ("proposal_merged", "proposal_merged")):
            events, result = result_resolution_thread(wait_kind, result_kind)
            for fact in (result, result_tombstone(result)):
                with self.subTest(wait_kind=wait_kind, removed="removed" in fact):
                    state, = VIEW.project(events, SCHEMA, message_lookup={result["id"]: fact}.get)
                    self.assertEqual((state["status"], state["holder"], state["rev"]), ("open", "role:worker", 3))
                    self.assertNotIn("wait", state)
                    self.assertEqual(state["wait_resolution"]["evidence"], {
                        "result_id": result["id"], "observed_at": event_time(4), "detail": {"fixture": True},
                    })
        events, notice = result_resolution_thread("publication_ci", "publication_recorded")
        for fact in (notice, result_tombstone(notice)):
            with self.subTest(removed="removed" in fact), self.assertRaisesRegex(
                    VIEW.ConversionError, "does not match the terminal wait result"):
                VIEW.project(events, SCHEMA, message_lookup={notice["id"]: fact}.get)

    def test_wait_result_resolution_refuses_altered_result_and_refs(self):
        events, result = result_resolution_thread("ci", "ci")
        result_id = result["id"]
        other = "f" * 32
        tail_id = events[-2]["id"]
        # An otherwise valid CI result for a different wait event cannot be reused.
        wrong_wait = {**result, **build_result(
            "ci", {**events[-2], "id": other}, holder="role:worker",
            observed_at=event_time(4), detail={"fixture": True})}
        transition = events[-1]
        bundle = json.loads(transition["body"]["proof_bundle"])
        evidence = bundle["evidence"]
        refs = [tail_id, result_id]
        for label, changed_evidence, changed_refs, fact in (
                ("wrong lookup id", evidence, refs, {**result, "id": other}),
                ("wrong deterministic id", {**evidence, "result_id": other}, [tail_id, other], {**result, "id": other}),
                ("wrong evidence id", {**evidence, "result_id": other}, refs, result),
                ("id only", {"result_id": result_id}, refs, result),
                ("extra evidence", {**evidence, "other": other}, refs, result),
                ("changed capture time", {**evidence, "observed_at": event_time(3)}, refs, result),
                ("changed detail", {**evidence, "detail": {"fixture": False}}, refs, result),
                ("unparsed detail", {**evidence, "detail": result["body"]["detail"]}, refs, result),
                ("wrong ref order", evidence, refs[::-1], result),
                ("missing ref", evidence, [tail_id], result),
                ("wrong wait", {**evidence, "result_id": wrong_wait["id"]}, [tail_id, wrong_wait["id"]], wrong_wait),
                ("wrong result ref", evidence, refs, {**result, "refs": [other]}),
                ("wrong author", evidence, refs, {**result, "author": "operator"}),
                ("wrong queue", evidence, refs, {**result, "queue": "notices"}),
        ):
            changed = {**transition, "refs": changed_refs, "body": {
                **transition["body"], **proof_fields({**bundle, "evidence": changed_evidence})}}
            with self.subTest(label=label), self.assertRaisesRegex(VIEW.ConversionError, "wait-result resolution"):
                VIEW.project([*events[:-1], changed], SCHEMA, message_lookup={changed_evidence["result_id"]: fact}.get)
        for field, value in (("wait_digest", "0" * 64), ("source_digest", "0" * 64), ("wait_rev", 1),
                             ("holder", "role:reviewer"), ("kind", "proposal_merged"),
                             ("detail", '{ "fixture": true }')):
            fact = {**result, "body": {**result["body"], field: value}}
            with self.subTest(field=field), self.assertRaisesRegex(VIEW.ConversionError, "invalid wait-result"):
                VIEW.project(events, SCHEMA, message_lookup={result_id: fact}.get)

    def test_wait_result_resolution_requires_an_exact_host_tombstone_binding(self):
        events, result = result_resolution_thread("ci", "ci")
        tombstone = result_tombstone(result)
        removal = tombstone["removed"]
        binding = removal["binding"]
        for removed in (
            {}, {key: value for key, value in removal.items() if key != "binding"},
            {**removal, "binding": {**binding, "author": "role:worker"}},
            {**removal, "binding": {**binding, "body_digest": "0" * 64}},
            {**removal, "binding": {**binding, "refs_digest": "0" * 64}},
            {**removal, "binding": {key: value for key, value in binding.items() if key != "deliver_at"}},
        ):
            with self.subTest(removed=removed), self.assertRaisesRegex(VIEW.ConversionError, "invalid wait-result"):
                VIEW.project(events, SCHEMA, message_lookup={result["id"]: {**tombstone, "removed": removed}}.get)
        # The observation timestamp is not part of the deterministic ID, but
        # remains authenticated by the body digest after the source retires.
        body = events[-1]["body"]
        bundle = json.loads(body["proof_bundle"])
        bundle["evidence"]["observed_at"] = event_time(3)
        body.update(proof_fields(bundle))
        with self.assertRaisesRegex(VIEW.ConversionError, "source binding"):
            VIEW.project(events, SCHEMA, message_lookup={result["id"]: tombstone}.get)

    def test_code_change_resolution_requires_a_matching_retained_binding(self):
        baseline, changed, snapshot_id = "a" * 64, "b" * 64, "c" * 64
        wait = {"kind": "code_change", "digest": baseline}
        evidence = {"snapshot_id": snapshot_id, "code_digest": changed}
        binding = {"id": snapshot_id, "code_digest": changed}
        lookup = {snapshot_id: binding}.get
        events = resolution_thread(wait, evidence)
        state = VIEW.project(events, SCHEMA, snapshot_lookup=lookup)[0]
        self.assertEqual(state["wait_resolution"]["evidence"], evidence)
        with self.assertRaisesRegex(VIEW.ConversionError, "only an outside-fact resolution"):
            VIEW.project([*events[:-1], {**events[-1], "refs": [events[-2]["id"], "a" * 32]}],
                         SCHEMA, snapshot_lookup=lookup)
        for bad_wait, bad_evidence in (
            (wait, {"claim": "Trust me"}), (wait, {"code_digest": changed}),
            (wait, {**evidence, "extra": "unbound"}), (wait, {**evidence, "snapshot_id": "bad"}),
            (wait, {**evidence, "code_digest": baseline}), ({"kind": "code_change"}, evidence),
        ):
            with self.subTest(wait=bad_wait, evidence=bad_evidence):
                with self.assertRaisesRegex(VIEW.ConversionError, "does not identify changed code"):
                    VIEW.project(resolution_thread(bad_wait, bad_evidence), SCHEMA, snapshot_lookup=lookup)
        for fact, error in ((None, "fact is missing"),
                            ({**binding, "id": "d" * 64}, "binding mismatch"),
                            ({**binding, "code_digest": "d" * 64}, "binding mismatch")):
            with self.subTest(fact=fact), self.assertRaisesRegex(VIEW.ConversionError, error):
                VIEW.project(events, SCHEMA, snapshot_lookup=lambda key: fact)

    def test_outside_fact_requires_an_exact_authorized_message_in_its_queue(self):
        wait = {"kind": "outside_fact", "queue": "notices", "observation": "Release installed"}
        message_id = "a" * 32
        evidence = {"queue": "notices", "message_id": message_id}
        events = resolution_thread(wait, evidence)
        notice = {"queue": "notices", "id": message_id, "author": "host",
                  "at": event_time(1), "body": {"body": wait["observation"]}}
        for patch_fields in ({"queue": "proposals"}, {"id": "b" * 32}, {"author": "role:worker"},
                             {"author": None}, {"removed": {}}, {"body": {"body": "Other release"}}):
            with self.subTest(patch_fields=patch_fields):
                with self.assertRaisesRegex(VIEW.ConversionError, "message does not match"):
                    VIEW.project(events, SCHEMA, message_lookup=lambda key: {**notice, **patch_fields})
        with self.assertRaisesRegex(VIEW.ConversionError, "fact is missing"):
            VIEW.project(events, SCHEMA, message_lookup={}.get)
        wrong_queue = resolution_thread({**wait, "queue": "proposals"}, {**evidence, "queue": "proposals"})
        with self.assertRaisesRegex(VIEW.ConversionError, "message does not match"):
            VIEW.project(wrong_queue, SCHEMA, message_lookup={message_id: notice}.get)

        predecessor = events[-2]["id"]
        for refs in ([predecessor], [predecessor, "b" * 32]):
            with self.subTest(refs=refs), self.assertRaisesRegex(
                    VIEW.ConversionError, "lacks its matching message reference"):
                VIEW.project([*events[:-1], {**events[-1], "refs": refs}], SCHEMA,
                             message_lookup={message_id: notice}.get)

        # A wait may name another declared queue. The trusted lookup enforces
        # queue ACLs; replay checks the exact queue, author, and observation.
        proposal_wait = {"kind": "outside_fact", "queue": "proposals",
                         "observation": "Release installed"}
        proposal_message = {"queue": "proposals", "id": message_id, "author": "host",
                            "at": event_time(1),
                            "body": {"title": "Release", "body": "Release installed"}}
        proposal = resolution_thread(proposal_wait,
                                     {"queue": "proposals", "message_id": message_id}, seq=5)
        self.assertEqual(VIEW.project(proposal, SCHEMA,
                                      message_lookup={message_id: proposal_message}.get)[0]
                         ["wait_resolution"]["evidence"]["queue"], "proposals")

    def test_outside_fact_checks_explicit_delivery_against_the_resolution_request(self):
        wait = {"kind": "outside_fact", "queue": "notices", "observation": "Release installed"}
        message_id = "a" * 32
        events = resolution_thread(wait, {"queue": "notices", "message_id": message_id})
        notice = {"queue": "notices", "id": message_id, "author": "host",
                  "at": event_time(1), "body": {"body": wait["observation"]}}
        due = {**notice, "deliver_at": event_time(3)}
        self.assertEqual(VIEW.project(events, SCHEMA, message_lookup={message_id: due}.get)[0]
                         ["status"], "open")
        for deliver_at, error in ((events[-1]["at"], "not available before"),
                                  (event_time(5), "not available before"),
                                  ("unknown", "delivery timestamp is unavailable")):
            with self.subTest(deliver_at=deliver_at), self.assertRaisesRegex(VIEW.ConversionError, error):
                VIEW.project(events, SCHEMA, message_lookup=lambda _key: {**notice, "deliver_at": deliver_at})
        for bad_at in (None, "2035-01-01T00:00:00"):
            with self.subTest(at=bad_at):
                with self.assertRaisesRegex(VIEW.ConversionError, "message timestamp is unavailable"):
                    VIEW.project(events, SCHEMA, message_lookup=lambda _key: {**notice, "at": bad_at})
                with self.assertRaisesRegex(VIEW.ConversionError, "resolution timestamp is unavailable"):
                    VIEW.project([*events[:-1], {**events[-1], "at": bad_at}], SCHEMA,
                                 message_lookup={message_id: notice}.get)

    def test_live_resolution_refuses_absent_and_failed_sources_and_unknown_kinds(self):
        def unavailable(_key):
            raise RuntimeError("private diagnostics")

        for key, wait, evidence in (
            ("snapshot_lookup", {"kind": "code_change", "digest": "a" * 64},
             {"snapshot_id": "b" * 64, "code_digest": "c" * 64}),
            ("message_lookup", {"kind": "outside_fact", "queue": "notices", "observation": "Fact"},
             {"queue": "notices", "message_id": "a" * 32}),
        ):
            events = resolution_thread(wait, evidence)
            for lookup in (None, unavailable):
                with self.subTest(key=key, lookup=lookup):
                    with self.assertRaisesRegex(VIEW.ConversionError, "source is unavailable$"):
                        VIEW.project(events, SCHEMA, **{key: lookup})
        for kind in ("deadline", "unknown"):
            with self.subTest(kind=kind), self.assertRaisesRegex(VIEW.ConversionError, "unsupported live wait"):
                VIEW.project(resolution_thread({"kind": kind}, {"claim": "observed"}), SCHEMA)

    def test_archived_wait_resolution_remains_a_projection(self):
        # The source's historical facts need not have survived archival conversion.
        for wait, evidence in (
            ({"kind": "code_change"}, {"legacy": "archival evidence"}),
            ({"kind": "outside_fact", "queue": "notices", "observation": "Release installed"},
             {"queue": "notices", "message_id": "a" * 32}),
        ):
            with self.subTest(kind=wait["kind"]):
                events = resolution_thread(wait, evidence)
                previous = []
                for event in events:
                    body = event["body"]
                    event.update(author="host", refs=previous,
                                 id=CONVERTER.legacy_chain_message_id(ITEM_A, body["rev"], body["kind"]))
                    event.pop("at")
                    previous = [event["id"]]
                state = VIEW.project(events, SCHEMA)[0]
                self.assertEqual(state["wait_resolution"]["evidence"], evidence)

    def test_live_resolution_extending_a_sealed_archive_still_requires_facts(self):
        wait = {"kind": "outside_fact", "queue": "notices", "observation": "Release installed"}
        message_id = "a" * 32
        *archive, live = resolution_thread(wait, {"queue": "notices", "message_id": message_id})
        previous = []
        for event in archive:
            body = event["body"]
            event.update(author="host", refs=previous,
                         id=CONVERTER.chain_message_id(ITEM_A, body["rev"], body["kind"]))
            previous = [event["id"]]
        manifest = VIEW.chain_manifest(archive)
        seal = row("transition", ITEM_A, 2, 4, author="host", status="blocked", refs=previous,
                   reason=VIEW.CHAIN_SEAL_REASON, body=canonical(manifest).decode().rstrip("\n"))
        seal["id"] = VIEW.chain_seal_id(ITEM_A, manifest["count"], manifest["digest"])
        live.update(seq=5, refs=[*previous, message_id])
        events = [*archive, seal, live]
        with self.assertRaisesRegex(VIEW.ConversionError, "source is unavailable"):
            VIEW.project(events, SCHEMA)
        notice = {"queue": "notices", "id": message_id, "author": "host",
                  "at": event_time(1), "body": {"body": wait["observation"]}}
        self.assertEqual(VIEW.project(events, SCHEMA, message_lookup={message_id: notice}.get)[0]["status"], "open")

    def test_object_resolution_requires_an_earlier_fully_replayed_terminal_target(self):
        target = [row("item", ITEM_B, 1, 1, author="role:worker"),
                  row("transition", ITEM_B, 2, 2, author="role:worker", status="dropped")]
        wait = {"kind": "object_resolved", "subject": {"type": "work_item", "id": ITEM_B}}
        projection = VIEW.project(target, SCHEMA)[0]
        proof = {"event": ITEM_B, "rev": 2, "state": "dropped",
                 "digest": hashlib.sha256(canonical(projection)).hexdigest()}
        waiter = resolution_thread(wait, proof, seq=4)
        self.assertEqual(VIEW.project(target + waiter, SCHEMA)[0]["wait_resolution"]["evidence"], proof)
        inventory = row("item", ITEM_B, 2, 1, author="host", status="dropped")
        inventory["id"] = CONVERTER.inventory_id(inventory["body"], inventory["refs"])
        for targets in ([], target[:1]):
            with self.subTest(targets=targets), self.assertRaisesRegex(VIEW.ConversionError, "terminal work evidence"):
                VIEW.project(targets + waiter, SCHEMA)
        # An inventory projection carries a different canonical digest, so the
        # native proof does not match it.
        with self.assertRaisesRegex(VIEW.ConversionError, "terminal work evidence"):
            VIEW.project([inventory] + waiter, SCHEMA)
        # The same archived inventory with its own exact digest does prove it:
        # inventory snapshots are host-validated projections.
        inventory_projection = VIEW.project([inventory], SCHEMA)[0]
        inventory_proof = {"event": ITEM_B, "rev": 2, "state": "dropped",
                           "digest": hashlib.sha256(canonical(inventory_projection)).hexdigest()}
        inventory_waiter = resolution_thread(wait, inventory_proof, seq=2)
        legacy = {**inventory, "id": CONVERTER.legacy_inventory_id(ITEM_B, 2, "dropped")}
        with self.assertRaisesRegex(VIEW.ConversionError, "terminal work evidence"):
            VIEW.project([legacy] + inventory_waiter, SCHEMA)
        self.assertEqual(VIEW.project([inventory] + inventory_waiter, SCHEMA)[0]["wait_resolution"]["evidence"],
                         inventory_proof)
        partial = [row("item", ITEM_B, 1, 1),
                   row("transition", ITEM_B, 2, 2, status="dropped")]
        with self.assertRaisesRegex(VIEW.ConversionError, "missing its immediate completion"):
            VIEW.project(partial, SCHEMA)
        for bad in ({"digest": "0" * 64}, {"state": "done"}, {"rev": 3}):
            with self.subTest(bad=bad), self.assertRaisesRegex(VIEW.ConversionError, "terminal work evidence"):
                VIEW.project(target + resolution_thread(wait, {**proof, **bad}, seq=4), SCHEMA)

    def test_object_resolution_uses_ranked_legacy_view_over_stale_inventory(self):
        seed = row("item", ITEM_B, 1, 1, author="host")
        seed["id"] = CONVERTER.legacy_chain_message_id(ITEM_B, 1, "item")
        done = row("transition", ITEM_B, 2, 2, author="host", status="done")
        done["id"] = CONVERTER.legacy_chain_message_id(ITEM_B, 2, "transition")
        completion = row("completion", ITEM_B, 2, 3, author="host", status="done",
                         **proof_fields({}))
        completion["id"] = CONVERTER.legacy_chain_message_id(ITEM_B, 2, "completion")
        stale = row("item", ITEM_B, 1, 4, author="host", status="open")
        stale["id"] = CONVERTER.inventory_id(stale["body"], stale["refs"])
        target = [seed, done, completion, stale]
        projection = VIEW.project(target, SCHEMA)[0]
        self.assertEqual((projection["rev"], projection["status"]), (2, "done"))

        wait = {"kind": "object_resolved",
                "subject": {"type": "work_item", "id": ITEM_B}}
        proof = {"event": ITEM_B, "rev": 2, "state": "done",
                 "digest": hashlib.sha256(canonical(projection)).hexdigest()}
        waiter = resolution_thread(wait, proof, seq=5)
        views = VIEW.project(target + waiter, SCHEMA)
        resolved = next(view for view in views if view["item"] == ITEM_A)
        self.assertEqual(resolved["wait_resolution"]["evidence"], proof)

    def test_object_resolution_rejects_historical_terminal_reopened_before_resolution(self):
        seed = row("item", ITEM_B, 1, 1, author="role:worker")
        done = row("transition", ITEM_B, 2, 2, author="role:worker", status="done")
        completion = row("completion", ITEM_B, 2, 3, author="role:worker", status="done",
                         **proof_fields({}))
        prefix = [seed, done, completion]
        projection = VIEW.project(prefix, SCHEMA)[0]
        proof = {"event": ITEM_B, "rev": 2, "state": "done",
                 "digest": hashlib.sha256(canonical(projection)).hexdigest()}
        reopen = row("transition", ITEM_B, 3, 4, author="role:worker", status="open",
                     reason="reopen for historical proof")
        target = prefix + [reopen]
        reopened = VIEW.project(target, SCHEMA)[0]
        self.assertEqual((reopened["status"], reopened["rev"]), ("open", 3))
        wait = {"kind": "object_resolved", "subject": {"type": "work_item", "id": ITEM_B}}
        waiter = resolution_thread(wait, proof, seq=5)
        # The target's last validated state before the resolution is open,
        # so the prior terminal proof cannot authorize it.
        with self.assertRaisesRegex(VIEW.ConversionError, "terminal work evidence"):
            VIEW.project(target + waiter, SCHEMA)
        # The later open revision itself is not terminal evidence.
        bad = {**proof, "rev": 3}
        with self.assertRaisesRegex(VIEW.ConversionError, "terminal work evidence"):
            VIEW.project(target + resolution_thread(wait, bad, seq=5), SCHEMA)

    def test_object_resolution_accepts_immutable_terminal_when_target_reopens_after_resolution(self):
        seed = row("item", ITEM_B, 1, 1, author="role:worker")
        done = row("transition", ITEM_B, 2, 2, author="role:worker", status="done")
        completion = row("completion", ITEM_B, 2, 3, author="role:worker", status="done",
                         **proof_fields({}))
        prefix = [seed, done, completion]
        projection = VIEW.project(prefix, SCHEMA)[0]
        proof = {"event": ITEM_B, "rev": 2, "state": "done",
                 "digest": hashlib.sha256(canonical(projection)).hexdigest()}
        wait = {"kind": "object_resolved", "subject": {"type": "work_item", "id": ITEM_B}}
        waiter = resolution_thread(wait, proof, seq=4)
        reopen = row("transition", ITEM_B, 3, 8, author="role:worker", status="open",
                     reason="reopen after historical proof")
        events = sorted(prefix + waiter + [reopen], key=lambda entry: entry["seq"])
        by_item: dict[str, list] = {}
        for entry in events:
            by_item.setdefault(entry["body"]["item"], []).append(entry)
        for lineage in by_item.values():
            previous = None
            for entry in sorted(lineage, key=lambda entry: entry["seq"]):
                entry["refs"] = [] if previous is None else [previous]
                previous = entry["id"]
        resolved = VIEW.project(events, SCHEMA)
        waiter_view = [view for view in resolved if view["item"] == ITEM_A][0]
        self.assertEqual(waiter_view["wait_resolution"]["evidence"], proof)
        # The later open revision itself is still not terminal evidence.
        bad = {**proof, "rev": 3}
        bad_waiter = resolution_thread(wait, bad, seq=4)
        bad_events = sorted(prefix + bad_waiter + [reopen], key=lambda entry: entry["seq"])
        # Repair refs for the fresh bad thread before replay.
        fresh: dict[str, list] = {}
        for entry in bad_events:
            fresh.setdefault(entry["body"]["item"], []).append(entry)
        for lineage in fresh.values():
            previous = None
            for entry in sorted(lineage, key=lambda entry: entry["seq"]):
                entry["refs"] = [] if previous is None else [previous]
                previous = entry["id"]
        with self.assertRaisesRegex(VIEW.ConversionError, "terminal work evidence"):
            VIEW.project(bad_events, SCHEMA)

    def test_object_resolution_cannot_use_mutually_dependent_terminal_evidence(self):
        def end(item, seq):
            return [row("transition", item, 4, seq, author="role:worker", status="dropped")]

        def waiting(item, target, seq, completion):
            wait = {"kind": "object_resolved", "subject": {"type": "work_item", "id": target}}
            proof = {"event": target, "rev": 4, "state": "dropped",
                     "digest": hashlib.sha256(canonical(completion["body"])).hexdigest()}
            return resolution_thread(wait, proof, item=item, seq=seq)

        a_tail, b_tail = end(ITEM_A, 5), end(ITEM_B, 11)
        events = (waiting(ITEM_A, ITEM_B, 1, b_tail[-1]) + a_tail
                  + waiting(ITEM_B, ITEM_A, 7, a_tail[-1]) + b_tail)
        with self.assertRaisesRegex(VIEW.ConversionError, "earlier terminal work evidence"):
            VIEW.project(events, SCHEMA)

    def test_object_resolution_allows_sequential_non_overlapping_waits(self):
        # A waits on B, resolves, becomes terminal; then B waits on A and
        # resolves. The waits never overlap, so both prove. A global
        # historical cycle check would falsely reject this; the timeline
        # accepts it because each target is last-terminal at its resolution.
        b_seed = row("item", ITEM_B, 1, 1, author="role:worker")
        b_done = row("transition", ITEM_B, 2, 2, author="role:worker", status="done")
        b_comp = row("completion", ITEM_B, 2, 3, author="role:worker", status="done",
                     **proof_fields({}))
        b_projection = VIEW.project([b_seed, b_done, b_comp], SCHEMA)[0]
        b_digest = hashlib.sha256(canonical(b_projection)).hexdigest()
        wait_ab = {"kind": "object_resolved", "subject": {"type": "work_item", "id": ITEM_B}}
        proof_ab = {"event": ITEM_B, "rev": 2, "state": "done", "digest": b_digest}
        a_waiter = resolution_thread(wait_ab, proof_ab, seq=4, item=ITEM_A)
        a_done = row("transition", ITEM_A, 4, 8, author="role:worker", status="done")
        a_comp = row("completion", ITEM_A, 4, 9, author="role:worker", status="done",
                     **proof_fields({}))
        interim = sorted([b_seed, b_done, b_comp] + a_waiter + [a_done, a_comp],
                         key=lambda entry: entry["seq"])
        repaired: dict[str, list] = {}
        for entry in interim:
            repaired.setdefault(entry["body"]["item"], []).append(entry)
        for lineage in repaired.values():
            previous = None
            for entry in sorted(lineage, key=lambda entry: entry["seq"]):
                entry["refs"] = [] if previous is None else [previous]
                previous = entry["id"]
        interim_views = VIEW.project(interim, SCHEMA)
        a_projection = [view for view in interim_views if view["item"] == ITEM_A][0]
        self.assertEqual((a_projection["status"], a_projection["rev"]), ("done", 4))
        a_digest = VIEW.terminal_digest_of(a_projection)
        wait_ba = {"kind": "object_resolved", "subject": {"type": "work_item", "id": ITEM_A}}
        proof_ba = {"event": ITEM_A, "rev": 4, "state": "done", "digest": a_digest}
        bundle_ba = {"wait_rev": 4,
                     "wait_digest": hashlib.sha256(canonical(wait_ba)).hexdigest(),
                     "evidence": proof_ba}
        b_reopen = row("transition", ITEM_B, 3, 10, author="role:worker", status="open",
                       reason="reopen b for sequential wait")
        b_blocked = row("transition", ITEM_B, 4, 11, author="role:worker",
                        status="blocked", holder="role:worker")
        b_wait = row("wait", ITEM_B, 4, 12, author="role:worker", status="blocked",
                     body=json.dumps(wait_ba))
        b_res = row("transition", ITEM_B, 5, 13, author="role:worker", holder="role:worker",
                    status="open", reason=VIEW.WAIT_RESOLUTION_REASON,
                    **proof_fields(bundle_ba))
        events = sorted(interim + [b_reopen, b_blocked, b_wait, b_res],
                        key=lambda entry: entry["seq"])
        repaired = {}
        for entry in events:
            repaired.setdefault(entry["body"]["item"], []).append(entry)
        for lineage in repaired.values():
            previous = None
            for entry in sorted(lineage, key=lambda entry: entry["seq"]):
                entry["refs"] = [] if previous is None else [previous]
                previous = entry["id"]
        views = VIEW.project(events, SCHEMA)
        waiter_view = [view for view in views if view["item"] == ITEM_B][0]
        self.assertEqual(waiter_view["wait_resolution"]["evidence"], proof_ba)

    def test_object_resolution_rejects_overlapping_active_waits(self):
        # Both completions precede both resolutions, yet the waits overlap:
        # at the second resolution the target's last validated state is open,
        # not the claimed terminal. Timeline validation rejects the overlap
        # without a separate global cycle check.
        def terminal_digest(item):
            seed = row("item", item, 1, 1, author="role:worker")
            done = row("transition", item, 2, 2, author="role:worker", status="done")
            completion = row("completion", item, 2, 3, author="role:worker",
                             status="done", **proof_fields({}))
            projection = VIEW.project([seed, done, completion], SCHEMA)[0]
            return hashlib.sha256(canonical(projection)).hexdigest()

        digest_a, digest_b = terminal_digest(ITEM_A), terminal_digest(ITEM_B)

        def cycled(item, waits_on, digest, seqs):
            seed_at, done_at, comp_at, reopen_at, blocked_at, wait_at, res_at = seqs
            seed = row("item", item, 1, seed_at, author="role:worker")
            done = row("transition", item, 2, done_at, author="role:worker", status="done")
            completion = row("completion", item, 2, comp_at, author="role:worker",
                             status="done", **proof_fields({}))
            reopen = row("transition", item, 3, reopen_at, author="role:worker",
                         status="open", reason=f"reopen {item[-4:]}")
            wait_obj = {"kind": "object_resolved",
                        "subject": {"type": "work_item", "id": waits_on}}
            evidence = {"event": waits_on, "rev": 2, "state": "done", "digest": digest}
            bundle = {"wait_rev": 4,
                      "wait_digest": hashlib.sha256(canonical(wait_obj)).hexdigest(),
                      "evidence": evidence}
            blocked = row("transition", item, 4, blocked_at, author="role:worker",
                          status="blocked", holder="role:worker")
            wait = row("wait", item, 4, wait_at, author="role:worker",
                       status="blocked", body=json.dumps(wait_obj))
            resolution = row("transition", item, 5, res_at, author="role:worker",
                             holder="role:worker", status="open",
                             reason=VIEW.WAIT_RESOLUTION_REASON, **proof_fields(bundle))
            return [seed, done, completion, reopen, blocked, wait, resolution]

        rows_a = cycled(ITEM_A, ITEM_B, digest_b, [1, 2, 3, 7, 8, 9, 10])
        rows_b = cycled(ITEM_B, ITEM_A, digest_a, [4, 5, 6, 11, 12, 13, 14])
        events = sorted(rows_a + rows_b, key=lambda entry: entry["seq"])
        # Repair native predecessor links per item after interleaving.
        by_item: dict[str, list] = {}
        for entry in events:
            by_item.setdefault(entry["body"]["item"], []).append(entry)
        for lineage in by_item.values():
            previous = None
            for entry in sorted(lineage, key=lambda entry: entry["seq"]):
                entry["refs"] = [] if previous is None else [previous]
                previous = entry["id"]
        with self.assertRaisesRegex(VIEW.ConversionError, "terminal work evidence"):
            VIEW.project(events, SCHEMA)

    def test_live_worker_cannot_take_another_roles_held_open_item(self):
        def history(holder):
            events = [
                row("item", ITEM_A, 1, 1, author="host", status="open"),
                row("transition", ITEM_A, 2, 2, author="host", status="blocked",
                    holder=holder),
                row("wait", ITEM_A, 2, 3, author="host", status="blocked",
                    holder=holder, body='{"kind":"code_change"}'),
                row("transition", ITEM_A, 3, 4, author="host", status="open",
                    holder=holder),
            ]
            previous = None
            for event in events:
                event["id"] = CONVERTER.chain_message_id(
                    ITEM_A, event["body"]["rev"], event["body"]["kind"])
                event["refs"] = [] if previous is None else [previous]
                previous = event["id"]
            manifest = VIEW.chain_manifest(events)
            seal = {
                "seq": 5,
                "id": VIEW.chain_seal_id(ITEM_A, manifest["count"], manifest["digest"]),
                "author": "host",
                "body": {"kind": "transition", "item": ITEM_A, "rev": 3,
                         "title": "Title", "status": "open",
                         "reason": VIEW.CHAIN_SEAL_REASON,
                         "body": VIEW.canonical(manifest).decode("utf-8").rstrip("\n")},
                "refs": [previous], "queue": "work",
            }
            live = row("transition", ITEM_A, 4, 6, author="role:worker",
                        status="doing", holder="role:worker")
            live["refs"] = [previous]
            return [*events, seal, live]

        reviewer_history = history("role:reviewer")
        archived = VIEW.project(reviewer_history[:-1], SCHEMA)
        self.assertEqual((archived[0]["status"], archived[0]["holder"]),
                         ("open", "role:reviewer"))
        with self.assertRaisesRegex(VIEW.ConversionError,
                                    "does not own held-open work"):
            VIEW.project(reviewer_history, SCHEMA)
        state = VIEW.project(history("role:worker"), SCHEMA)
        self.assertEqual((state[0]["status"], state[0]["holder"]),
                         ("doing", "role:worker"))

    def test_native_thread_requires_linked_predecessors(self):
        seed = row("item", ITEM_A, 1, 1, refs=["e" * 32])
        transition = row("transition", ITEM_A, 2, 2, status="blocked",
                         refs=[seed["id"]])
        wait = row("wait", ITEM_A, 2, 3, status="blocked", body='{"kind": "code_change"}',
                   refs=[transition["id"]])

        state = VIEW.project([seed, transition, wait], SCHEMA)
        self.assertEqual((state[0]["rev"], state[0]["status"], state[0]["wait"]),
                         (2, "blocked", {"kind": "code_change"}))

        for refs in ([], [seed["id"], transition["id"]]):
            with self.subTest(refs=refs):
                broken_wait = {**wait, "refs": refs}
                with self.assertRaisesRegex(VIEW.ConversionError,
                                            "native work event refs do not follow"):
                    VIEW.project([seed, transition, broken_wait], SCHEMA)

    def test_waits_match_blocked_and_doing_source_rules(self):
        wait_body = '{"kind":"code_change"}'
        seed = row("item", ITEM_A, 1, 1)
        with self.assertRaisesRegex(VIEW.ConversionError, "neither blocked nor doing"):
            VIEW.project([seed, row("wait", ITEM_A, 1, 2, status="open", body=wait_body)], SCHEMA)

        done = row("transition", ITEM_A, 2, 2, status="done")
        with self.assertRaisesRegex(VIEW.ConversionError, "missing its immediate completion"):
            VIEW.project([seed, done,
                          row("wait", ITEM_A, 2, 3, status="done", body=wait_body)], SCHEMA)

        blocked_seed = row("item", ITEM_A, 1, 1, status="blocked")
        with self.assertRaisesRegex(VIEW.ConversionError, "missing its same-revision wait"):
            VIEW.project([blocked_seed], SCHEMA)

        blocked = row("transition", ITEM_A, 2, 2, status="blocked")
        with self.assertRaisesRegex(VIEW.ConversionError, "missing its same-revision wait"):
            VIEW.project([seed, blocked], SCHEMA)
        wrong_revision = row("wait", ITEM_A, 3, 3, status="blocked", body=wait_body)
        with self.assertRaisesRegex(VIEW.ConversionError, "work wait revision mismatch"):
            VIEW.project([seed, blocked, wrong_revision], SCHEMA)
        following = row("transition", ITEM_A, 3, 3, status="doing", refs=[blocked["id"]])
        with self.assertRaisesRegex(VIEW.ConversionError, "missing its same-revision wait"):
            VIEW.project([seed, blocked, following], SCHEMA)

        wait = row("wait", ITEM_A, 2, 3, status="blocked", body=wait_body)
        duplicate = row("wait", ITEM_A, 2, 4, status="blocked", body=wait_body)
        with self.assertRaisesRegex(VIEW.ConversionError, "duplicate work wait"):
            VIEW.project([seed, blocked, wait, duplicate], SCHEMA)

        # A blocked imported seed carries its wait as the next same-revision event.
        seed_wait = row("wait", ITEM_A, 1, 2, status="blocked", body=wait_body)
        blocked_view = VIEW.project([blocked_seed, seed_wait], SCHEMA)[0]
        self.assertEqual(blocked_view["wait"], {"kind": "code_change"})

        # A partial inventory projection is not a lifecycle seed and has no wait event.
        inventory = row("item", ITEM_A, 3, 1, status="blocked")
        inventory["id"] = CONVERTER.inventory_id(inventory["body"], inventory["refs"])
        inventory_view = VIEW.project([inventory], SCHEMA)[0]
        self.assertEqual(inventory_view["status"], "blocked")
        self.assertNotIn("wait", inventory_view)

        doing = row("transition", ITEM_A, 2, 2, status="doing")
        doing_view = VIEW.project([seed, doing], SCHEMA)[0]
        self.assertNotIn("wait", doing_view)
        doing_wait = row("wait", ITEM_A, 2, 3, status="doing", body=wait_body)
        doing_view = VIEW.project([seed, doing, doing_wait], SCHEMA)[0]
        self.assertEqual(doing_view["wait"], {"kind": "code_change"})

    def test_native_thread_forks_fail_closed(self):
        seed = row("item", ITEM_A, 1, 1)
        transition = row("transition", ITEM_A, 2, 2, refs=[seed["id"]])
        fork = row("wait", ITEM_A, 2, 3, status="open", body="{}",
                   refs=[seed["id"]])

        with self.assertRaisesRegex(VIEW.ConversionError,
                                    "native work event refs do not follow") as error:
            VIEW.project([seed, transition, fork], SCHEMA)
        self.assertIn(fork["id"], str(error.exception))

    def test_invalid_sealed_lifecycle_is_not_masked_by_inventory(self):
        seed = row("item", ITEM_A, 1, 1, body="description")
        seed["id"] = CONVERTER.chain_message_id(ITEM_A, 1, "item")
        gap = row("transition", ITEM_A, 3, 2, status="blocked", body="gap",
                  refs=[seed["id"]])
        gap["id"] = CONVERTER.chain_message_id(ITEM_A, 3, "transition")
        manifest = VIEW.chain_manifest([seed, gap])
        seal = {"seq": 3,
                "id": VIEW.chain_seal_id(ITEM_A, manifest["count"], manifest["digest"]),
                "body": {"kind": "transition", "item": ITEM_A, "rev": 3,
                         "title": "Title", "status": "blocked", "reason": "chain-seal-v1",
                         "body": VIEW.canonical(manifest).decode("utf-8").rstrip("\n")},
                "refs": [gap["id"]], "queue": "work"}
        inventory = row("item", ITEM_A, 4, 4, status="doing", body="usable snapshot")
        inventory["id"] = CONVERTER.inventory_id(inventory["body"], inventory["refs"])

        with self.assertRaisesRegex(VIEW.ConversionError, "revision gap"):
            VIEW.project([seed, gap, seal, inventory], SCHEMA)

    def test_invalid_v1_archival_chain_falls_back_to_valid_inventory(self):
        seed = row("item", ITEM_A, 1, 1, body="description")
        seed["id"] = CONVERTER.legacy_chain_message_id(ITEM_A, 1, "item")
        gap = row("transition", ITEM_A, 5, 2, status="blocked", body="gapped archive")
        gap["id"] = CONVERTER.legacy_chain_message_id(ITEM_A, 5, "transition")
        inventory = row("item", ITEM_A, 4, 3, status="doing", body="usable snapshot")
        inventory["id"] = CONVERTER.inventory_id(inventory["body"], inventory["refs"])

        state = VIEW.project([seed, gap, inventory], SCHEMA)

        self.assertEqual((state[0]["rev"], state[0]["status"], state[0]["body"]),
                         (4, "doing", "usable snapshot"))
        with self.assertRaisesRegex(VIEW.ConversionError, "revision gap"):
            VIEW.project([seed, gap], SCHEMA)

    def test_replay_rejects_malformed_item_and_wait_smoke_refs(self):
        for refs in (["g" * 32], ["a" * 32, "a" * 32]):
            seed = row("item", ITEM_A, 1, 1, smoke_refs=refs, author="host")
            seed["id"] = CONVERTER.chain_message_id(ITEM_A, 1, "item")
            with self.subTest(refs=refs), self.assertRaisesRegex(
                    VIEW.ConversionError, "smoke_refs"):
                VIEW.project([seed], SCHEMA)

        misplaced = row("completion", ITEM_B, 1, 1, status="dropped",
                        smoke_refs=["b" * 32], author="host")
        misplaced["id"] = CONVERTER.chain_message_id(ITEM_B, 1, "completion")
        with self.assertRaisesRegex(VIEW.ConversionError, "only valid on item or transition"):
            VIEW.project([misplaced], SCHEMA)

        seed = row("item", ITEM_A, 1, 1, status="blocked", author="host")
        seed["id"] = CONVERTER.chain_message_id(ITEM_A, 1, "item")
        wait_payload = json.dumps(
            {"kind": "deadline", "at": "2035-01-01T00:00:00+00:00",
             "smoke_refs": ["g" * 32]}, sort_keys=True, separators=(",", ":"))
        wait = row("wait", ITEM_A, 1, 2, status="blocked", body=wait_payload,
                   refs=[seed["id"]], author="host")
        wait["id"] = CONVERTER.chain_message_id(ITEM_A, 1, "wait")
        manifest = CONVERTER.chain_manifest([seed, wait])
        last = wait["body"]
        seal_body = {"kind": "transition", "item": ITEM_A, "rev": 1,
                     "title": last["title"], "status": "blocked",
                     "reason": CONVERTER.CHAIN_SEAL_REASON,
                     "body": canonical(manifest).decode("utf-8").rstrip("\n")}
        seal = {"queue": "work", "seq": 3, "id": CONVERTER.chain_seal_id(
                    ITEM_A, manifest["count"], manifest["digest"]),
                "author": "host", "body": seal_body, "refs": [manifest["last"]]}
        with self.assertRaisesRegex(VIEW.ConversionError, "wait smoke_refs"):
            VIEW.project([seed, wait, seal], SCHEMA)

    def test_non_live_message_ids_are_combined_once_for_many_events(self):
        inventory_item = f"wi_{100:032x}"
        inventory = row("item", inventory_item, 4, 1, status="doing")
        inventory["id"] = CONVERTER.inventory_id(inventory["body"], inventory["refs"])
        messages = [inventory]
        expected_items = {inventory_item}
        expected_revisions = {inventory_item: 4}
        seq = 2
        for index in range(32):
            item = f"wi_{index:032x}"
            seed = row("item", item, 1, seq)
            transition = row("transition", item, 2, seq + 1, status="doing",
                             refs=[seed["id"]])
            messages.extend((seed, transition))
            expected_items.add(item)
            expected_revisions[item] = 2
            seq += 2

        with patch.object(VIEW, "non_live_message_ids",
                          wraps=VIEW.non_live_message_ids) as combine:
            views = VIEW.project(messages, SCHEMA)

        self.assertEqual(len(messages), 65)
        self.assertEqual(combine.call_count, 1)
        self.assertEqual({view["item"] for view in views}, expected_items)
        self.assertEqual({view["item"]: view["rev"] for view in views},
                         expected_revisions)

    def test_later_inventory_beats_an_older_legacy_chain(self):
        seed = row("item", ITEM_A, 1, 1, body="old full description")
        seed["id"] = CONVERTER.legacy_chain_message_id(ITEM_A, 1, "item")
        transition = row("transition", ITEM_A, 2, 2, status="doing",
                         body="old full description")
        transition["id"] = CONVERTER.legacy_chain_message_id(ITEM_A, 2, "transition")
        inventory = row("item", ITEM_A, 3, 3, status="blocked",
                        body="new current inventory")
        inventory["id"] = CONVERTER.inventory_id(inventory["body"], inventory["refs"])

        state = VIEW.project([seed, transition, inventory], SCHEMA)

        self.assertEqual((state[0]["rev"], state[0]["status"], state[0]["body"]),
                         (3, "blocked", "new current inventory"))

    def test_unsealed_v2_falls_back_to_inventory_newer_than_legacy_chain(self):
        seed = row("item", ITEM_A, 1, 1, body="old full description")
        seed["id"] = CONVERTER.legacy_chain_message_id(ITEM_A, 1, "item")
        transition = row("transition", ITEM_A, 2, 2, status="doing",
                         body="old full description")
        transition["id"] = CONVERTER.legacy_chain_message_id(ITEM_A, 2, "transition")
        inventory = row("item", ITEM_A, 3, 3, status="blocked",
                        body="new current inventory")
        inventory["id"] = CONVERTER.inventory_id(inventory["body"], inventory["refs"])
        partial = row("item", ITEM_A, 1, 4, body="partial v2 prefix")
        partial["id"] = CONVERTER.chain_message_id(ITEM_A, 1, "item")

        state = VIEW.project([seed, transition, inventory, partial], SCHEMA)

        self.assertEqual((state[0]["rev"], state[0]["status"], state[0]["body"]),
                         (3, "blocked", "new current inventory"))

    def test_later_inventory_beats_an_older_sealed_v2_chain(self):
        seed = row("item", ITEM_A, 1, 1, body="full description")
        seed["id"] = CONVERTER.chain_message_id(ITEM_A, 1, "item")
        transition = row("transition", ITEM_A, 2, 2, status="doing",
                         body="full description")
        transition["id"] = CONVERTER.chain_message_id(ITEM_A, 2, "transition")
        transition["refs"] = [seed["id"]]
        manifest = VIEW.chain_manifest([seed, transition])
        seal = {"seq": 3, "id": VIEW.chain_seal_id(ITEM_A, manifest["count"],
                                                       manifest["digest"]),
                "body": {"kind": "transition", "item": ITEM_A, "rev": 2,
                         "title": "Title", "status": "doing", "reason": "chain-seal-v1",
                         "body": VIEW.canonical(manifest).decode("utf-8").rstrip("\n")},
                "refs": [transition["id"]], "queue": "work"}
        inventory = row("item", ITEM_A, 3, 4, status="blocked",
                        body="new current inventory")
        inventory["id"] = CONVERTER.inventory_id(inventory["body"], inventory["refs"])
        partial = row("transition", ITEM_A, 3, 5, status="blocked",
                      body="partial v2 extension")
        partial["id"] = CONVERTER.chain_message_id(ITEM_A, 3, "transition")
        partial["refs"] = [transition["id"]]

        state = VIEW.project([seed, transition, seal, inventory, partial], SCHEMA)

        self.assertEqual((state[0]["rev"], state[0]["status"], state[0]["body"]),
                         (3, "blocked", "new current inventory"))

    def test_sealed_v2_chain_wins_inventory_revision_ties(self):
        seed = row("item", ITEM_A, 1, 1, body="full description")
        seed["id"] = CONVERTER.chain_message_id(ITEM_A, 1, "item")
        transition = row("transition", ITEM_A, 2, 2, status="doing",
                         body="full description")
        transition["id"] = CONVERTER.chain_message_id(ITEM_A, 2, "transition")
        transition["refs"] = [seed["id"]]
        manifest = VIEW.chain_manifest([seed, transition])
        seal = {"seq": 3, "id": VIEW.chain_seal_id(ITEM_A, manifest["count"],
                                                       manifest["digest"]),
                "body": {"kind": "transition", "item": ITEM_A, "rev": 2,
                         "title": "Title", "status": "doing", "reason": "chain-seal-v1",
                         "body": VIEW.canonical(manifest).decode("utf-8").rstrip("\n")},
                "refs": [transition["id"]], "queue": "work"}
        inventory = row("item", ITEM_A, 2, 4, status="doing", body="full description")
        inventory["id"] = CONVERTER.inventory_id(inventory["body"], inventory["refs"])
        legacy_seed = row("item", ITEM_A, 1, 5, body="legacy description")
        legacy_seed["id"] = CONVERTER.legacy_chain_message_id(ITEM_A, 1, "item")
        legacy_transition = row("transition", ITEM_A, 2, 6, status="doing",
                                body="legacy description")
        legacy_transition["id"] = CONVERTER.legacy_chain_message_id(ITEM_A, 2, "transition")

        state = VIEW.project([seed, transition, seal, inventory,
                              legacy_seed, legacy_transition], SCHEMA)

        self.assertEqual((state[0]["rev"], state[0]["status"], state[0]["kind"],
                          state[0]["body"]),
                         (2, "doing", "transition", "full description"))

    def test_legacy_chain_wins_inventory_revision_ties(self):
        seed = row("item", ITEM_A, 1, 1, body="full description")
        seed["id"] = CONVERTER.legacy_chain_message_id(ITEM_A, 1, "item")
        transition = row("transition", ITEM_A, 2, 2, status="doing",
                         body="full description")
        transition["id"] = CONVERTER.legacy_chain_message_id(ITEM_A, 2, "transition")
        inventory = row("item", ITEM_A, 2, 3, status="doing",
                        body="full description")
        inventory["id"] = CONVERTER.inventory_id(inventory["body"], inventory["refs"])

        state = VIEW.project([seed, transition, inventory], SCHEMA)

        self.assertEqual((state[0]["rev"], state[0]["status"], state[0]["body"]),
                         (2, "doing", "full description"))

    def test_inventory_v2_requires_exact_body_and_ordered_refs(self):
        inventory = row("item", ITEM_A, 3, 1, status="blocked", author="host",
                        refs=["a" * 32, "b" * 32])
        inventory["id"] = CONVERTER.inventory_id(inventory["body"], inventory["refs"])
        self.assertEqual(VIEW.project([inventory], SCHEMA), [inventory["body"]])
        for changed in ({"refs": inventory["refs"][::-1]}, {"refs": []},
                        {"body": {**inventory["body"], "title": "other"}}, {"author": "role:worker"}):
            with self.subTest(changed=changed), self.assertRaisesRegex(VIEW.ConversionError, "author"):
                VIEW.project([{**inventory, **changed}], SCHEMA)

    def test_noninitial_inventory_is_a_complete_current_view(self):
        inventory = row("item", ITEM_A, 3, 1, status="blocked", body="current view")
        inventory["id"] = CONVERTER.inventory_id(inventory["body"], inventory["refs"])

        state = VIEW.project([inventory], SCHEMA)

        self.assertEqual(len(state), 1)
        self.assertEqual((state[0]["rev"], state[0]["status"], state[0]["body"]),
                         (3, "blocked", "current view"))

    def test_live_worker_drop_is_one_event_completion(self):
        seed = row("item", ITEM_A, 1, 1, author="role:worker", status="open")
        dropped = row("transition", ITEM_A, 2, 2, author="role:worker",
                      status="dropped", reason="Abandoned")
        view, = VIEW.project([seed, dropped], SCHEMA)
        self.assertEqual((view["kind"], view["status"], view["rev"]),
                         ("completion", "dropped", 2))
        self.assertEqual(view["reason"], "Abandoned")
        host_seed = row("item", ITEM_B, 1, 1, status="open")
        host_drop = row("transition", ITEM_B, 2, 2,
                        status="dropped", reason="Abandoned")
        with self.assertRaisesRegex(VIEW.ConversionError,
                                    "missing its immediate completion"):
            VIEW.project([host_seed, host_drop], SCHEMA)

    def test_terminal_transition_requires_an_immediate_nonmutating_receipt(self):
        seed = row("item", ITEM_A, 1, 1)
        done = row("transition", ITEM_A, 2, 2, status="done", reason="Accepted",
                   snapshot="a" * 64, checks=["unit"])
        with self.assertRaisesRegex(VIEW.ConversionError, "missing its immediate completion"):
            VIEW.project([seed, done], SCHEMA)

        completion_fields = {"status": "done", "reason": "Accepted",
                             "snapshot": "a" * 64, "checks": ["unit"]}
        receipt = row("completion", ITEM_A, 2, 3, **completion_fields,
                       **proof_fields({"contract": "test"}))
        view = VIEW.project([seed, done, receipt], SCHEMA)[0]
        self.assertEqual((view["kind"], view["status"], view["reason"], view["snapshot"]),
                         ("completion", "done", "Accepted", "a" * 64))

        unproved = row("completion", ITEM_A, 2, 3, **completion_fields)
        with self.assertRaisesRegex(VIEW.ConversionError, "no digest-bound proof bundle"):
            VIEW.project([seed, done, unproved], SCHEMA)

        for name, value in (("reason", "Rewritten"), ("snapshot", "b" * 64),
                            ("checks", ["other"]), ("holder", "role:worker")):
            fields = {**completion_fields, name: value}
            rewritten = row("completion", ITEM_A, 2, 3, **fields,
                            **proof_fields({"contract": "test"}))
            with self.subTest(field=name), self.assertRaisesRegex(
                    VIEW.ConversionError, "rewrites terminal transition state"):
                VIEW.project([seed, done, rewritten], SCHEMA)

        for name in ("snapshot", "checks"):
            fields = dict(completion_fields)
            fields.pop(name)
            omitted = row("completion", ITEM_A, 2, 3, **fields,
                          **proof_fields({"contract": "test"}))
            with self.subTest(omitted=name), self.assertRaisesRegex(
                    VIEW.ConversionError, "omits terminal transition field"):
                VIEW.project([seed, done, omitted], SCHEMA)

        delayed = row("transition", ITEM_A, 3, 3, status="open")
        with self.assertRaisesRegex(VIEW.ConversionError, "missing its immediate completion"):
            VIEW.project([seed, done, delayed], SCHEMA)
        duplicate = row("completion", ITEM_A, 2, 4, **completion_fields,
                        **proof_fields({"contract": "test"}))
        with self.assertRaisesRegex(VIEW.ConversionError, "duplicate work completion"):
            VIEW.project([seed, done, receipt, duplicate], SCHEMA)

        dropped = row("transition", ITEM_B, 2, 2, status="dropped", reason="Abandoned")
        with self.assertRaisesRegex(VIEW.ConversionError, "missing its immediate completion"):
            VIEW.project([row("item", ITEM_B, 1, 1), dropped], SCHEMA)
        dropped_receipt = row("completion", ITEM_B, 2, 3, status="dropped",
                              reason="Abandoned")
        self.assertEqual(VIEW.project([row("item", ITEM_B, 1, 1), dropped,
                                       dropped_receipt], SCHEMA)[0]["status"], "dropped")

        inventory = row("item", ITEM_B, 4, 4, status="done")
        inventory["id"] = CONVERTER.inventory_id(inventory["body"], inventory["refs"])
        self.assertEqual(VIEW.project([inventory], SCHEMA)[0]["status"], "done")

    def test_noninitial_inventory_survives_an_unsealed_v2_seed(self):
        inventory = row("item", ITEM_A, 3, 1, status="doing", body="current view")
        inventory["id"] = CONVERTER.inventory_id(inventory["body"], inventory["refs"])
        seed = row("item", ITEM_A, 1, 2, body="partial conversion")
        seed["id"] = CONVERTER.chain_message_id(ITEM_A, 1, "item")

        state = VIEW.project([inventory, seed], SCHEMA)

        self.assertEqual(len(state), 1)
        self.assertEqual((state[0]["rev"], state[0]["status"], state[0]["body"]),
                         (3, "doing", "current view"))

    def test_replay_keeps_declared_fields_and_sorts_items(self):
        seed_b = row("item", ITEM_B, 1, 1, title="B", status="open", body="B body",
                     origin=canonical("b-origin").decode(),
                     holder="role:worker")
        seed_a = row("item", ITEM_A, 1, 2, title="A", status="open", body="A body")
        transition_a = row("transition", ITEM_A, 2, 3, title="A", status="blocked",
                           body="A body", holder="role:auditor", reason="Waiting")
        wait_a = row("wait", ITEM_A, 2, 4, title="A", status="blocked", body="{\"kind\": \"ci\"}")
        completion_transition_a = row("transition", ITEM_A, 3, 5, title="A", status="done",
                                       body="A body", reason="Finished")
        completion_a = row("completion", ITEM_A, 3, 6, title="A", status="done",
                           body="A body", reason="Finished", snapshot="c" * 64,
                           **proof_fields({"statement": "Attested"}))
        pending = VIEW.project([seed_b, seed_a, transition_a, wait_a], SCHEMA)
        self.assertEqual(pending[0]["wait"], {"kind": "ci"})
        self.assertEqual(pending[0]["holder"], "role:auditor")
        items = VIEW.project([seed_b, seed_a, transition_a, wait_a,
                              completion_transition_a, completion_a], SCHEMA)
        self.assertEqual([item["item"] for item in items], [ITEM_A, ITEM_B])
        self.assertEqual(items[1], seed_b["body"])
        self.assertEqual(items[0]["rev"], 3)
        self.assertNotIn("wait", items[0])
        self.assertNotIn("holder", items[0])
        self.assertEqual(items[0]["reason"], "Finished")
        self.assertEqual(items[0]["snapshot"], "c" * 64)
        self.assertEqual(items[0]["proof"], proof_fields({"statement": "Attested"})["proof"])
        self.assertEqual(items[0]["proof_bundle"],
                         canonical({"statement": "Attested"}).decode("utf-8"))
        self.assertEqual(items[0]["status"], "done")

    def test_transition_replaces_state_clearing_wait_and_proof_fields(self):
        seed = row("item", ITEM_A, 1, 1, body="Body", holder="role:worker",
                   snapshot="a" * 64, checks=["a"], **proof_fields({"statement": "Seed"}),
                   origin=canonical("origin").decode())
        transition = row("transition", ITEM_A, 2, 2, status="doing", body="Body")
        wait = row("wait", ITEM_A, 2, 3, status="doing", body="{\"kind\": \"ci\"}")
        following = row("transition", ITEM_A, 3, 4, status="doing", body="Body")
        items = VIEW.project([seed, transition, wait, following], SCHEMA)
        self.assertNotIn("wait", items[0])
        self.assertNotIn("holder", items[0])
        self.assertNotIn("snapshot", items[0])
        self.assertNotIn("checks", items[0])
        self.assertNotIn("proof", items[0])
        self.assertNotIn("proof_bundle", items[0])
        self.assertEqual(json.loads(items[0]["origin"]), "origin")

    def test_completion_records_existing_terminal_status_only(self):
        seed = row("item", ITEM_A, 1, 1)
        invented = row("completion", ITEM_A, 1, 2, status="done", **proof_fields({}))
        with self.assertRaisesRegex(VIEW.ConversionError, "no terminal state transition"):
            VIEW.project([seed, invented], SCHEMA)

        done = row("transition", ITEM_A, 2, 2, status="done")
        changed = row("completion", ITEM_A, 2, 3, status="dropped", **proof_fields({}))
        with self.assertRaisesRegex(VIEW.ConversionError, "disagrees with terminal state"):
            VIEW.project([seed, done, changed], SCHEMA)

        completion = row("completion", ITEM_A, 2, 3, status="done", **proof_fields({}))
        view = VIEW.project([seed, done, completion], SCHEMA)[0]
        self.assertEqual((view["status"], view["rev"]), ("done", 2))

        early_retirement = row("completion", ITEM_A, 1, 2, status="dropped",
                               reason="Exhausted")
        with self.assertRaisesRegex(VIEW.ConversionError, "no terminal state transition"):
            VIEW.project([seed, early_retirement], SCHEMA)

        exhausted = [seed]
        previous = seed
        for rev in range(2, MAX_REVISIONS + 1):
            transition = row("transition", ITEM_A, rev, rev, refs=[previous["id"]],
                             status="open", smoke_refs=[("a" if rev % 2 else "b") * 32])
            exhausted.append(transition)
            previous = transition
        retirement = row("completion", ITEM_A, MAX_REVISIONS, MAX_REVISIONS + 1,
                         refs=[previous["id"]], status="dropped", reason="Exhausted")
        retired = VIEW.project([*exhausted, retirement], SCHEMA)[0]
        self.assertEqual((retired["status"], retired["rev"], retired["reason"]),
                         ("dropped", MAX_REVISIONS, "Exhausted"))
        padded_retirement = row("completion", ITEM_A, MAX_REVISIONS, MAX_REVISIONS + 1,
                                 refs=[previous["id"]], status="dropped",
                                 reason=" Exhausted ")
        with self.assertRaisesRegex(VIEW.ConversionError, "no terminal state transition"):
            VIEW.project([*exhausted, padded_retirement], SCHEMA)

    def test_replay_refuses_missing_malformed_mismatched_and_orphan_bundles(self):
        seed = row("item", ITEM_A, 1, 1)
        done = row("transition", ITEM_A, 2, 2, status="done")
        valid = proof_fields({"statement": "Attested", "attachment": {"name": "log"}})
        # This JSON number overflows to infinity on parsing; its raw digest still matches.
        nonfinite = ('{"completion_evidence":{"statement":"ok","value":1e999},'
                     f'"completion_policy":"{HOLDER_ATTESTATION}"}}\n')
        cases = (
            ({"proof": valid["proof"]}, "bundle is missing"),
            ({"proof": hashlib.sha256(nonfinite.encode()).hexdigest(), "proof_bundle": nonfinite},
             "malformed work proof bundle"),
            ({**valid, "proof_bundle": "{"}, "malformed work proof bundle"),
            ({**valid, "proof_bundle": '{"statement":"Changed"}\n'}, "does not match"),
            ({**valid, "proof_bundle": '{"statement": "Attested", "attachment": {"name": "log"}}'},
             "not canonical JSON"),
            ({"proof_bundle": valid["proof_bundle"]}, "orphan work proof bundle"),
            ({**valid, "proof_bundle": '{"s":"' + "\u00e9" * 70000 + '"}\n'},
             "exceeds its byte bound"),
        )
        for fields, expected in cases:
            with self.subTest(expected=expected):
                with self.assertRaises(VIEW.ConversionError) as caught:
                    VIEW.project([seed, done, row("completion", ITEM_A, 2, 3, status="done",
                                                  **fields)], SCHEMA)
                self.assertIn(expected, str(caught.exception))
                self.assertLessEqual(len(str(caught.exception)), 1024)

    def test_done_completion_rejects_invalid_completion_formats(self):
        seed = row("item", ITEM_A, 1, 1, author="role:worker")
        done = row("transition", ITEM_A, 2, 2, status="done", author="role:worker")
        attested = {"completion_policy": HOLDER_ATTESTATION}
        evidence = {"statement": "Attested"}
        deep = None
        for _ in range(MAX_EVIDENCE_DEPTH):
            deep = [deep]
        overhead = len(canonical({"statement": ""}))
        oversized = {"statement": "é" + "a" * (MAX_EVIDENCE_BYTES - overhead - 1)}
        cases = (
            ({"completion_policy": "unknown_v1"}, "unknown completion contract"),
            ({"completion_policy": VERIFIED_SNAPSHOT, "completion_evidence": evidence}, "inline evidence"),
            ({"completion_evidence": evidence}, "inline evidence"),
            (attested, "evidence object is required"),
            ({**attested, "completion_evidence": [evidence]}, "evidence object is required"),
            ({**attested, "completion_evidence": {"statement": " \t"}}, r"evidence\.statement is required"),
            ({**attested, "completion_evidence": {**evidence, "attachment": deep}}, "format depth"),
            ({**attested, "completion_evidence": oversized}, "exceeds maximum_evidence_bytes"),
        )
        for bundle, error in cases:
            with self.subTest(error=error), self.assertRaisesRegex(VIEW.ConversionError, error):
                completion = row("completion", ITEM_A, 2, 3, status="done",
                                 author="role:worker", **proof_fields(bundle))
                VIEW.project([seed, done, completion], SCHEMA)

    def test_holder_attestation_accepts_exact_evidence_size_and_depth_limits(self):
        nested = None
        for _ in range(MAX_EVIDENCE_DEPTH - 1):
            nested = [nested]
        empty = {"statement": "", "nested": nested}
        evidence = {"statement": "a" * (MAX_EVIDENCE_BYTES - len(canonical(empty))),
                    "nested": nested}
        self.assertEqual(len(canonical(evidence)), MAX_EVIDENCE_BYTES)
        bundle = {"completion_policy": HOLDER_ATTESTATION, "completion_evidence": evidence}
        fields = proof_fields(bundle)
        self.assertLessEqual(len(fields["proof_bundle"].encode("utf-8")), MAX_EVENT_BYTES)
        seed = row("item", ITEM_A, 1, 1, author="role:worker")
        done = row("transition", ITEM_A, 2, 2, status="done", author="role:worker")
        receipt = row("completion", ITEM_A, 2, 3, status="done", author="role:worker", **fields)
        self.assertEqual(VIEW.project([seed, done, receipt], SCHEMA)[0]["status"], "done")

    def test_dropped_completion_rejects_either_completion_field_even_if_null(self):
        seed = row("item", ITEM_A, 1, 1)
        dropped = row("transition", ITEM_A, 2, 2, status="dropped",
                      reason="Superseded")
        receipt = row("completion", ITEM_A, 2, 3, status="dropped",
                      reason="Superseded")
        self.assertEqual(VIEW.project([seed, dropped, receipt], SCHEMA)[0]["status"], "dropped")
        for field in ("completion_policy", "completion_evidence"):
            bad = {**receipt, "body": {**receipt["body"], **proof_fields({field: None})}}
            with self.subTest(field=field), self.assertRaisesRegex(VIEW.ConversionError, "only done"):
                VIEW.project([seed, dropped, bad], SCHEMA)

    def test_host_legacy_completion_checks_format_without_requiring_receipts(self):
        events = [row("item", ITEM_A, 1, 1, author="host"),
                  row("transition", ITEM_A, 2, 2, status="done", author="host"),
                  row("completion", ITEM_A, 2, 3, status="done", author="host")]
        refs = []
        for event in events:
            body = event["body"]
            event.update(id=CONVERTER.legacy_chain_message_id(ITEM_A, body["rev"], body["kind"]), refs=refs)
            refs = [event["id"]]
        # Replay does not need historical verification receipts or role policy.
        for metadata in ({}, {"completion_policy": VERIFIED_SNAPSHOT},
                         {"completion_policy": VERIFIED_SNAPSHOT, "completion_evidence": None}):
            with self.subTest(metadata=metadata):
                fields = proof_fields({"verification": {"archived": True}, **metadata})
                events[-1]["body"].update(fields)
                state = VIEW.project(events, SCHEMA)[0]
                self.assertEqual((state["kind"], state["status"], state["proof_bundle"]),
                                 ("completion", "done", fields["proof_bundle"]))
        events[-1]["body"].update(proof_fields({"completion_policy": "unknown_v1"}))
        with self.assertRaisesRegex(VIEW.ConversionError, "unknown completion contract"):
            VIEW.project(events, SCHEMA)

    def test_replay_refuses_a_lone_surrogate_proof_bundle(self):
        seed = row("item", ITEM_A, 1, 1)
        done = row("transition", ITEM_A, 2, 2, status="done")
        payload = '{"statement":"\ud800"}\n'  # lone surrogate, not UTF-8 encodable
        digest = hashlib.sha256(payload.encode("utf-8", "surrogatepass")).hexdigest()
        completion = row("completion", ITEM_A, 2, 3, status="done", proof=digest,
                         proof_bundle=payload)
        with self.assertRaises(VIEW.ConversionError) as caught:
            VIEW.project([seed, done, completion], SCHEMA)
        self.assertNotIsInstance(caught.exception, UnicodeEncodeError)
        self.assertIn("work proof bundle", str(caught.exception))
        self.assertLessEqual(len(str(caught.exception)), 1024)

    def test_refuses_malformed_and_out_of_order_messages(self):
        seed = row("item", ITEM_A, 1, 1)
        transition = row("transition", ITEM_A, 2, 2, status="doing")
        chain = [seed, transition]
        terminal_transition = row("transition", ITEM_A, 2, 2, status="done")
        terminal_chain = [seed, terminal_transition]

        def altered(base, **fields):
            return {**base, "body": {**base["body"], **fields}}

        cases = (
            ([seed, {**transition, "id": seed["id"]}], "duplicate work message id"),
            ([altered(seed, kind="reopen")], "outside the declaration"),
            ([altered(seed, rev=2)], "not at revision 1"),
            ([seed, row("item", ITEM_A, 1, 5)], "duplicate work item seed"),
            ([seed, row("transition", ITEM_A, 3, 5, refs=[seed["id"]])],
             "revision gap"),
            ([transition], "has no seed"),
            ([*chain, row("wait", ITEM_A, 3, 5, refs=[transition["id"]],
                         status="doing", body="{}")],
             "revision mismatch"),
            ([*chain, row("wait", ITEM_A, 2, 5, refs=[transition["id"]],
                         status="doing", body="{")],
             "malformed work wait"),
            ([*chain, row("wait", ITEM_A, 2, 5, refs=[transition["id"]],
                         status="doing", body="[]")],
             "not an object"),
            ([*chain, row("wait", ITEM_A, 2, 5, refs=[transition["id"]],
                         status="doing", body='{"n": NaN}')],
             "malformed work wait"),
            ([*chain, row("wait", ITEM_A, 2, 5, refs=[transition["id"]],
                         status="blocked", body="{}")],
             "disagrees"),
            ([*chain, row("completion", ITEM_A, 3, 5, refs=[transition["id"]],
                               status="dropped")],
             "revision mismatch"),
            ([*chain, row("completion", ITEM_A, 2, 5, refs=[transition["id"]],
                               status="open")],
             "status is not terminal"),
            ([*terminal_chain,
              row("completion", ITEM_A, 2, 3, refs=[terminal_transition["id"]],
                  status="done", **proof_fields({})),
              row("completion", ITEM_A, 2, 4, refs=[f"{3:032x}"], status="dropped")],
             "duplicate work completion"),
            ([{**seed, "body": {**seed["body"], "extra": 1}}], "undeclared work fields"),
            ([{**seed, "body": {**seed["body"], "title": "x" * 201}}],
             "declared string bound"),
            ([{**seed, "seq": True}], "invalid sequence"),
            ([{**seed, "id": "Z" * 32}], "invalid message id"),
            ([{**seed, "body": []}], "non-object body"),
        )
        for messages, expected in cases:
            with self.subTest(expected=expected):
                with self.assertRaises(VIEW.ConversionError) as caught:
                    VIEW.project(messages, SCHEMA)
                self.assertIn(expected, str(caught.exception))
        self.assertEqual(len(VIEW.project([*terminal_chain,
                                           row("completion", ITEM_A, 2, 3,
                                               refs=[terminal_transition["id"]],
                                               status="done", **proof_fields({}))], SCHEMA)), 1)


class ContinuationRules(unittest.TestCase):
    @staticmethod
    def source(item=ITEM_A, seq=1, origin=None):
        fields = {"author": "role:worker", "body": "Description", "scope": "Accepted scope"}
        if origin is not None:
            fields["origin"] = canonical(origin).decode()
        return [row(kind, item, rev, seq + i, status=status, **fields)
                for i, (kind, rev, status) in enumerate((
                    ("item", 1, "open"), ("transition", 2, "continued"),
                    ("completion", 2, "continued")))]

    @staticmethod
    def edge(source, target, **changes):
        body = {"kind": "continuation", **{
            f"{end}_{field}": value
            for end, event in (("source", source), ("target", target))
            for field, value in (("item", event["body"]["item"]), ("event", event["id"]),
                                 ("rev", event["body"]["rev"]))}, **changes}
        identifier = VIEW.work_lineage.edge_id(body["source_item"], body["source_event"], body["target_item"])
        return {"id": identifier, "queue": "work_lineage", "author": "role:worker",
                "message": {"body": body, "refs": [body["source_event"], body["target_event"]]},
                "seq": 1, "removed": False}

    @staticmethod
    def page(*edges, **fields):
        return {"rows": list(edges), "view_at": event_time(0), "more": False,
                "pending": False, "next": None, **fields}

    def test_continued_requires_a_valid_receipt_and_exact_outgoing_edge(self):
        seed, close, receipt = self.source()
        target = row("item", ITEM_B, 1, 4, author="role:worker")
        edge = self.edge(close, target)
        events = [seed, close, receipt, target]
        query = lambda _: self.page(edge)
        view = VIEW.project(events, SCHEMA, queue_query=query)[0]
        self.assertEqual(view, receipt["body"])
        with self.assertRaisesRegex(VIEW.ConversionError, "requires a lineage query"):
            VIEW.project(events, SCHEMA)
        with self.assertRaisesRegex(VIEW.ConversionError, "no outgoing edge"):
            VIEW.project(events, SCHEMA, queue_query=lambda _: self.page())
        with self.assertRaisesRegex(VIEW.ConversionError, "missing its immediate completion"):
            VIEW.project([seed, close, target], SCHEMA, queue_query=query)
        cases = [({"rev": 3}, "revision mismatch"), ({"status": "dropped"}, "disagrees"),
                 (proof_fields({"completion_policy": VERIFIED_SNAPSHOT}), "proof fields"),
                 ({"scope": "Changed scope"}, "changes accepted scope"),
                 ({"body": "Changed description"}, "immutable description")]
        for fields, error in cases:
            with self.subTest(fields=fields), self.assertRaisesRegex(VIEW.ConversionError, error):
                VIEW.project([seed, close, {**receipt, "body": {**receipt["body"], **fields}}, target],
                             SCHEMA, queue_query=query)
        for status in ("open", "doing", "done", "dropped", "continued"):
            after = row("transition", ITEM_A, 3, 5, status=status, author="role:worker", refs=[receipt["id"]])
            with self.subTest(status=status), self.assertRaisesRegex(VIEW.ConversionError, "cannot transition again"):
                VIEW.project([*events, after], SCHEMA, queue_query=query)
        after = row("transition", ITEM_A, 3, 5, status="open", author="role:worker", refs=[close["id"]])
        later_receipt = {**receipt, "seq": 6, "refs": [after["id"]]}
        with self.assertRaisesRegex(VIEW.ConversionError, "missing its immediate completion"):
            VIEW.project([seed, close, target, after, later_receipt], SCHEMA, queue_query=query)

    def test_continuation_edge_append_recovers_after_partial_publication(self):
        seed, close, receipt = self.source()
        target = row("item", ITEM_B, 1, 4, author="role:worker")
        with tempfile.TemporaryDirectory() as root:
            store = QueueStore(Path(root), parse_queues(QUEUES))

            def append_work(event):
                store.append("work", event["body"], "role:worker",
                             id=event["id"], refs=event["refs"])

            def query(args):
                return query_queue(store, args["queue"], "role:worker",
                                   query=args["query"], cursor=args.get("cursor"))

            # An incomplete source thread is not a view.
            append_work(target)
            append_work(seed)
            append_work(close)
            with self.assertRaisesRegex(VIEW.ConversionError, "immediate completion"):
                VIEW.project_by_id(query, ITEM_A, SCHEMA, direction="outgoing")
            append_work(receipt)
            # Even a completed continued thread needs its cross-queue proof.
            with self.assertRaisesRegex(VIEW.ConversionError, "no outgoing edge"):
                VIEW.project_by_id(query, ITEM_A, SCHEMA, direction="outgoing")

            edge = self.edge(close, target)
            body, refs = edge["message"]["body"], edge["message"]["refs"]
            for _ in range(2):  # uncertain append retries use the same immutable identity
                store.append("work_lineage", body, "role:worker", id=edge["id"], refs=refs)
            result = VIEW.project_by_id(query, ITEM_A, SCHEMA, direction="outgoing")
            self.assertEqual(result["item"]["status"], "continued")
            self.assertEqual(result["lineage"]["edges"], [{"id": edge["id"], **body}])

    def test_worker_authorship_and_immutable_content_at_closure(self):
        events = self.source()
        for i in (1, 2):
            for author in (None, "host", "operator", "role:reviewer"):
                altered = events.copy()
                altered[i] = {**events[i], "author": author}
                with self.subTest(i=i, author=author), self.assertRaisesRegex(VIEW.ConversionError, "worker-authored"):
                    VIEW.project(altered, SCHEMA)
        seed, close, receipt = events
        cases = [({**seed, "body": {k: v for k, v in seed["body"].items() if k != "scope"}}, close,
                  "cannot introduce or change scope"),
                 (seed, {**close, "body": {**close["body"], "scope": "Changed", "reason": "New scope"}},
                  "cannot introduce or change scope"),
                 (seed, {**close, "body": {**close["body"], "title": "Changed"}}, "immutable title"),
                 (seed, {**close, "body": {k: v for k, v in close["body"].items() if k != "body"}},
                  "immutable description"),
                 (seed, {**close, "refs": [seed["id"], "0" * 32]}, "refs do not follow")]
        for initial, closing, error in cases:
            with self.subTest(error=error), self.assertRaisesRegex(VIEW.ConversionError, error):
                VIEW.project([initial, closing, receipt], SCHEMA)
        with self.assertRaisesRegex(VIEW.ConversionError, "no terminal state transition"):
            VIEW.project([seed, {**receipt, "body": {**receipt["body"], "rev": 1}, "refs": [seed["id"]]}], SCHEMA)

    def test_endpoints_must_be_exact_validated_work_state_events(self):
        seed, close, receipt = self.source()
        target = row("item", ITEM_B, 1, 4, author="role:worker")
        doing = row("transition", ITEM_B, 2, 5, status="doing", holder="role:worker", author="role:worker")
        wait = row("wait", ITEM_B, 2, 6, status="doing", body='{"kind":"code_change"}', author="role:worker")
        events = [seed, close, receipt, target, doing, wait]
        good = self.edge(close, target)  # Historical, not the current target revision.
        self.assertEqual(VIEW.project(events, SCHEMA,
                                      queue_query=lambda _args: self.page(good))[0]["status"],
                         "continued")
        cases = [(self.edge(seed, target), "not a worker continued transition"),
                 (self.edge(receipt, target), "not a worker continued transition"),
                 (self.edge(close, target, source_rev=1), "source event does not match"),
                 (self.edge(close, target, source_event="0" * 32), "source event has no validated"),
                 (self.edge(close, target, target_rev=2), "target event does not match"),
                 (self.edge(close, target, target_event=seed["id"]), "target event does not match"),
                 (self.edge(close, wait), "target event has no validated"),
                 (self.edge(close, target, target_event="0" * 32), "target event has no validated")]
        state_events = {event["id"]: (event, event["body"])
                        for event in (seed, close, receipt, target, doing)}

        def lookup_event(_endpoint, event):
            return state_events.get(event)

        for edge, error in cases:
            with self.subTest(edge=edge), self.assertRaisesRegex(VIEW.ConversionError, error):
                VIEW._lineage_page(lambda _args: self.page(edge), lookup_event,
                                   ITEM_A, "outgoing")
        malformed = {**doing, "refs": [close["id"]]}
        with self.assertRaisesRegex(VIEW.ConversionError, "refs do not follow"):
            VIEW.project([seed, close, receipt, target, malformed], SCHEMA,
                         queue_query=lambda _: self.page(self.edge(close, malformed)))

    def test_endpoint_from_conversion_requires_its_seal(self):
        events = self.source()
        inventory = row("item", ITEM_B, 1, 4, author="host")
        inventory["id"] = CONVERTER.inventory_id(inventory["body"], [])
        converted = row("item", ITEM_B, 1, 5, author="host")
        converted["id"] = CONVERTER.chain_message_id(ITEM_B, 1, "item")
        material = [{k: converted[k] for k in ("id", "body", "refs")}]
        manifest = CONVERTER.chain_manifest(material)
        seal = row("transition", ITEM_B, 1, 6, author="host", refs=[converted["id"]],
                   reason=VIEW.CHAIN_SEAL_REASON, body=canonical(manifest).decode().rstrip("\n"))
        seal["id"] = CONVERTER.chain_seal_id(ITEM_B, manifest["count"], manifest["digest"])
        query = lambda _: self.page(self.edge(events[1], converted))
        with self.assertRaisesRegex(VIEW.ConversionError, "target event has no validated"):
            VIEW.project([*events, inventory, converted], SCHEMA, queue_query=query)
        self.assertEqual(VIEW.project([*events, inventory, converted, seal], SCHEMA,
                                      queue_query=query)[0]["status"], "continued")

    def test_continued_is_never_object_resolution_evidence(self):
        source = self.source()
        target = row("item", ITEM_B, 1, 4, author="role:worker")
        edge = self.edge(source[1], target)
        wait = {"kind": "object_resolved", "subject": {"type": "work_item", "id": ITEM_A}}
        digest = VIEW.terminal_digest_of(source[-1]["body"])
        for state, error in (("continued", "matching terminal reference"),
                             ("done", "matching earlier terminal work evidence"),
                             ("dropped", "matching earlier terminal work evidence")):
            resolution = resolution_thread(wait, {"event": ITEM_A, "rev": 2, "state": state,
                                                  "digest": digest}, item="wi_" + "c" * 32, seq=5)
            with self.subTest(state=state), self.assertRaisesRegex(VIEW.ConversionError, error):
                VIEW.project([*source, target, *resolution], SCHEMA, queue_query=lambda _: self.page(edge))

    def test_indexed_by_id_pages_split_merge_and_refuse_removed_evidence(self):
        a = self.source()
        b = self.source(ITEM_B, seq=4)
        c = row("item", "wi_" + "c" * 32, 1, 7, author="role:worker")
        ab, ac, bc = self.edge(a[1], b[0]), self.edge(a[1], c), self.edge(b[1], c)
        with tempfile.TemporaryDirectory() as root:
            store = QueueStore(Path(root), parse_queues(QUEUES))
            created = {}
            for event in [*a, *b, c]:
                stored = store.append("work", event["body"], event["author"],
                                      id=event["id"], refs=event["refs"])
                if event["body"]["kind"] == "item":
                    created[event["body"]["item"]] = stored["at"]
            for edge in (ab, ac, bc):
                store.append("work_lineage", edge["message"]["body"], edge["author"],
                             id=edge["id"], refs=edge["message"]["refs"])

            reads = []

            def query(args):
                reads.append((args["queue"], args["query"]["scope"]["value"]))
                return query_queue(store, args["queue"], "role:worker", query=args["query"], cursor=args.get("cursor"))

            for item, direction, expected, neighbor in (
                    (ITEM_A, "outgoing", (ac, ab), c["body"]["item"]),
                    (c["body"]["item"], "incoming", (bc, ac), ITEM_B)):
                with self.subTest(direction=direction):
                    reads.clear()
                    first = VIEW.project_by_id(query, item, SCHEMA, direction=direction, limit=1)
                    self.assertEqual(set(reads), {("work_lineage", item), ("work", item), ("work", neighbor)})
                    self.assertEqual(len(reads), 3)
                    self.assertEqual(first["item"], {**(a[-1] if item == ITEM_A else c)["body"],
                                                     "created_at": created[item]})
                    cursor = first["lineage"]["next"]
                    self.assertIsInstance(cursor, str)
                    second = VIEW.project_by_id(query, item, SCHEMA, direction=direction, limit=1, cursor=cursor)
                    for view, edge in zip((first, second), expected):
                        self.assertEqual(view["lineage"]["edges"], [{"id": edge["id"], **edge["message"]["body"]}])
                    self.assertIsNone(second["lineage"]["next"])
                    self.assertEqual(first["lineage"]["view_at"], second["lineage"]["view_at"])
            store.remove(c["id"], "operator")
            with self.assertRaisesRegex(VIEW.ConversionError, "removed"):
                VIEW.project_by_id(query, ITEM_A, SCHEMA, limit=1)
            store.remove(a[1]["id"], "operator")
            with self.assertRaisesRegex(VIEW.ConversionError, "removed"):
                VIEW.project_by_id(query, ITEM_B, SCHEMA, direction="incoming")

    def test_by_id_lineage_replays_resolved_wait_dependencies(self):
        item_c, item_d, item_e = ("wi_" + letter * 32 for letter in "cde")
        inherited_message = "a" * 32
        dependency = [row("item", item_d, 1, 1, author="role:worker"),
                      row("transition", item_d, 2, 2, author="role:worker", status="dropped")]
        dependency_view = VIEW.project(dependency, SCHEMA)[0]
        wait = {"kind": "object_resolved", "subject": {"type": "work_item", "id": item_d}}
        evidence = {"event": item_d, "rev": 2, "state": "dropped",
                    "digest": hashlib.sha256(canonical(dependency_view)).hexdigest()}
        target = resolution_thread(wait, evidence, item=ITEM_B, seq=4)
        target.append(row("transition", ITEM_B, 4, 8, author="role:worker",
                          status="dropped"))
        target_view = next(view for view in VIEW.project([*dependency, *target], SCHEMA)
                           if view["item"] == ITEM_B)
        source_wait = {"kind": "object_resolved", "subject": {"type": "work_item", "id": ITEM_B}}
        source_evidence = {"event": ITEM_B, "rev": 4, "state": "dropped",
                           "digest": VIEW.terminal_digest_of(target_view)}
        source = resolution_thread(source_wait, source_evidence, seq=10)
        source[0]["body"]["origin"] = canonical(inherited_message).decode()
        continued = row("transition", ITEM_A, 4, 14, author="role:worker", status="continued")
        receipt = row("completion", ITEM_A, 4, 15, author="role:worker", status="continued")
        source.extend((continued, receipt))
        successor = row("item", item_c, 1, 16, author="role:worker",
                        origin=canonical(ITEM_A).decode())
        unrelated = row("item", item_e, 1, 17, author="role:worker")
        edge = self.edge(continued, successor)

        with tempfile.TemporaryDirectory() as root:
            store = QueueStore(Path(root), parse_queues(QUEUES))
            events = [*dependency, *target, *source, successor, unrelated]
            for event in events:
                store.append("work", event["body"], event["author"],
                             id=event["id"], refs=event["refs"], now=event_time(event["seq"]))
            store.append("work_lineage", edge["message"]["body"], edge["author"],
                         id=edge["id"], refs=edge["message"]["refs"])
            reads = []

            def query(args):
                scope = args["query"]["scope"]["value"]
                reads.append((args["queue"], scope))
                return query_queue(store, args["queue"], "role:worker",
                                   query=args["query"], cursor=args.get("cursor"))

            outgoing = VIEW.project_by_id(query, ITEM_A, SCHEMA, direction="outgoing", limit=1)
            self.assertEqual(outgoing["item"]["status"], "continued")
            self.assertEqual(outgoing["item"]["origin"], canonical(inherited_message).decode())
            self.assertEqual(outgoing["lineage"]["edges"], [{"id": edge["id"], **edge["message"]["body"]}])
            self.assertIn(("work", ITEM_B), reads)
            self.assertIn(("work", item_d), reads)

            reads.clear()
            incoming = VIEW.project_by_id(query, item_c, SCHEMA, direction="incoming", limit=1)
            self.assertEqual(incoming["item"]["origin"], canonical(ITEM_A).decode())
            self.assertEqual(incoming["lineage"]["edges"], [{"id": edge["id"], **edge["message"]["body"]}])
            self.assertIn(("work", ITEM_B), reads)
            self.assertIn(("work", item_d), reads)
            ancestor = VIEW.project_by_id(query, ITEM_A, SCHEMA, direction="incoming", limit=1)
            self.assertEqual(ancestor["item"]["origin"], canonical(inherited_message).decode())

            reads.clear()
            with self.assertRaisesRegex(VIEW.ConversionError, "dependency page limit"):
                VIEW.project_by_id(query, ITEM_A, SCHEMA, dependency_page_limit=1)
            self.assertNotIn(("work", item_d), reads)

            for event in target:
                store.remove(event["id"], "operator")
            with self.assertRaisesRegex(VIEW.ConversionError, "removed, null|terminal work evidence"):
                VIEW.project_by_id(query, ITEM_A, SCHEMA, direction="outgoing", limit=1)
            self.assertEqual(VIEW.project_by_id(query, item_e, SCHEMA)["item"],
                             {**unrelated["body"], "created_at": event_time(unrelated["seq"])})

    def test_continuation_proofs_query_by_source_event_not_sibling_page(self):
        source_old = row("transition", ITEM_A, 2, 1, status="continued", author="role:worker")
        source_new = row("transition", ITEM_A, 2, 2, status="continued", author="role:worker")
        sources = (source_old, source_new)
        events = {event["id"]: (event, event["body"]) for event in sources}
        lookup = {event["id"]: (event, event["body"]) for event in sources}
        with tempfile.TemporaryDirectory() as root:
            store = QueueStore(Path(root), parse_queues(QUEUES))
            for event in sources:
                store.append("work", event["body"], "role:worker", id=event["id"], refs=event["refs"])

            older_target = row("item", ITEM_B, 1, 3, author="role:worker")
            store.append("work", older_target["body"], "role:worker", id=older_target["id"], refs=[])
            lookup[older_target["id"]] = (older_target, older_target["body"])
            older_edge = self.edge(source_old, older_target)
            store.append("work_lineage", older_edge["message"]["body"], "role:worker",
                         id=older_edge["id"], refs=older_edge["message"]["refs"])

            for index in range(100):
                target_item = f"wi_{index + 100:032x}"
                target = row("item", target_item, 1, index + 10, author="role:worker")
                store.append("work", target["body"], "role:worker", id=target["id"], refs=[])
                lookup[target["id"]] = (target, target["body"])
                edge = self.edge(source_new, target)
                store.append("work_lineage", edge["message"]["body"], "role:worker",
                             id=edge["id"], refs=edge["message"]["refs"])

            reads = []

            def query(args):
                scope = args["query"]["scope"]
                reads.append(scope)
                return query_queue(store, args["queue"], "role:worker",
                                   query=args["query"], cursor=args.get("cursor"))

            def lookup_event(endpoint, event):
                result = lookup.get(event)
                return result if result is not None and result[1]["item"] == endpoint else None

            VIEW._require_continuations(events, query, lookup_event)

        self.assertEqual(len(reads), 2)
        self.assertEqual({scope["field"] for scope in reads}, {"body.source_event"})
        self.assertEqual({scope["value"] for scope in reads}, {source_old["id"], source_new["id"]})

    def test_revised_split_merge_inherits_origins_and_preserves_done_proof(self):
        item_c, item_d, item_e = ("wi_" + letter * 32 for letter in "cde")
        adopted_message, other_message = "e" * 32, "f" * 32
        a = [
            row("item", ITEM_A, 1, 1, author="role:worker", title="Initial title",
                body="Initial description", scope="Accepted scope",
                origin=canonical(adopted_message).decode()),
            row("transition", ITEM_A, 2, 2, author="role:worker", status="doing",
                holder="role:worker", title="Revised title", body="Revised description",
                scope="Accepted scope", reason="Revise the active work"),
            row("transition", ITEM_A, 3, 3, author="role:worker", status="continued",
                title="Revised title", body="Revised description", scope="Accepted scope"),
            row("completion", ITEM_A, 3, 4, author="role:worker", status="continued",
                title="Revised title", body="Revised description", scope="Accepted scope"),
        ]
        b = self.source(ITEM_B, seq=5, origin=ITEM_A)
        c = row("item", item_c, 1, 8, author="role:worker", title="Split successor",
                body="C description", origin=canonical(ITEM_A).decode())
        d = self.source(item_d, seq=9, origin=other_message)
        e = [
            row("item", item_e, 1, 12, author="role:worker", title="Merged successor",
                body="Merged description", origin=canonical(ITEM_B).decode()),
            row("transition", item_e, 2, 13, author="role:worker", status="doing",
                holder="role:worker", title="Merged successor", body="Merged description",
                reason="Take up merged work"),
            row("transition", item_e, 3, 14, author="role:worker", status="done",
                title="Merged successor", body="Merged description", reason="Finish merged work"),
            row("completion", item_e, 3, 15, author="role:worker", status="done",
                title="Merged successor", body="Merged description", reason="Finish merged work",
                **proof_fields({})),
        ]
        # A splits into B and C; B and the pre-existing D merge into E.
        edges = (self.edge(a[2], b[0]), self.edge(a[2], c),
                 self.edge(b[1], e[0]), self.edge(d[1], e[0]))
        events = [*a, *b, c, *d, *e]

        with tempfile.TemporaryDirectory() as root:
            store = QueueStore(Path(root), parse_queues(QUEUES))
            for event in events:
                store.append("work", event["body"], event["author"],
                             id=event["id"], refs=event["refs"])
            for edge in edges:
                store.append("work_lineage", edge["message"]["body"], edge["author"],
                             id=edge["id"], refs=edge["message"]["refs"])

            reads = []

            def query(args):
                reads.append((args["queue"], args["query"]["scope"]["value"]))
                return query_queue(store, args["queue"], "role:worker",
                                   query=args["query"], cursor=args.get("cursor"))

            projected = VIEW.project(events, SCHEMA, queue_query=query)
            by_item = {view["item"]: view for view in projected}
            self.assertEqual(by_item[ITEM_A]["title"], "Revised title")
            self.assertEqual(by_item[ITEM_A]["body"], "Revised description")
            self.assertEqual(by_item[ITEM_A]["status"], "continued")
            self.assertEqual(by_item[item_e]["status"], "done")
            self.assertEqual(by_item[item_e]["proof"], e[-1]["body"]["proof"])
            self.assertEqual(by_item[item_e]["proof_bundle"], canonical({}).decode())
            self.assertTrue(all(view["status"] != "dropped" for view in projected))

            def inherited_from(final_item):
                pending, visited, origins = [final_item], set(), set()
                while pending:
                    item = pending.pop()
                    if item in visited:
                        continue
                    visited.add(item)
                    cursor = stamp = None
                    while True:
                        view = VIEW.project_by_id(query, item, SCHEMA, direction="incoming",
                                                  limit=1, cursor=cursor)
                        self.assertIsNotNone(view)
                        self.assertNotEqual(view["item"]["status"], "dropped")
                        if item == ITEM_A:
                            self.assertEqual(view["item"]["title"], "Revised title")
                            self.assertEqual(view["item"]["body"], "Revised description")
                        origin = view["item"].get("origin")
                        if origin is not None:
                            origins.add(json.loads(origin))
                        page = view["lineage"]
                        if stamp is not None:
                            self.assertEqual(page["view_at"], stamp)
                        stamp = page["view_at"]
                        pending.extend(edge["source_item"] for edge in page["edges"])
                        cursor = page["next"]
                        if cursor is None:
                            break
                return visited, origins

            c_visited, c_origins = inherited_from(item_c)
            e_visited, e_origins = inherited_from(item_e)
            self.assertEqual(c_visited, {ITEM_A, item_c})
            self.assertEqual(e_visited, {ITEM_A, ITEM_B, item_d, item_e})
            self.assertIn(adopted_message, c_origins)
            self.assertIn(adopted_message, e_origins)
            self.assertIn(other_message, e_origins)
            self.assertTrue(all(queue in ("work", "work_lineage") for queue, _ in reads))
            self.assertTrue(any(queue == "work_lineage" and scope == item_e
                                for queue, scope in reads))


class LifecycleCompanionRecovery(unittest.TestCase):
    def test_lifecycle_companions_recover_after_partial_publication(self):
        seed_id, blocked_id, wait_id, transition_id, completion_id = (
            CONVERTER.legacy_chain_message_id(ITEM_A, 1, "item"),
            CONVERTER.legacy_chain_message_id(ITEM_A, 2, "transition"),
            CONVERTER.legacy_chain_message_id(ITEM_A, 2, "wait"),
            CONVERTER.legacy_chain_message_id(ITEM_A, 3, "transition"),
            CONVERTER.legacy_chain_message_id(ITEM_A, 3, "completion"))
        seed = {"kind": "item", "item": ITEM_A, "rev": 1, "title": "Title",
                "status": "open", "body": "Description", "scope": "Accepted scope"}
        blocked = {"kind": "transition", "item": ITEM_A, "rev": 2, "title": "Title",
                   "status": "blocked", "holder": "role:worker", "body": "Description",
                   "scope": "Accepted scope"}
        wait = {"kind": "wait", "item": ITEM_A, "rev": 2, "title": "Title",
                "status": "blocked", "body": json.dumps({"kind": "code_change"},
                                                            separators=(",", ":"))}
        transition = {"kind": "transition", "item": ITEM_A, "rev": 3, "title": "Title",
                      "status": "dropped", "body": "Description",
                      "scope": "Accepted scope", "reason": "Work abandoned"}
        completion = {"kind": "completion", "item": ITEM_A, "rev": 3, "title": "Title",
                      "status": "dropped", "body": "Description",
                      "scope": "Accepted scope", "reason": "Work abandoned"}
        with tempfile.TemporaryDirectory() as root:
            store = QueueStore(Path(root), parse_queues(QUEUES))

            # A converted archival chain uses deterministic v1 ids and host authorship;
            # unlike a live worker drop, its transition and completion are separate.
            def append(identifier, body, refs):
                return store.append("work", body, "host", id=identifier, refs=refs)

            def query(args):
                return query_queue(store, args["queue"], "role:worker",
                                   query=args["query"], cursor=args.get("cursor"))

            append(seed_id, seed, [])
            append(blocked_id, blocked, [seed_id])
            with self.assertRaisesRegex(VIEW.ConversionError, "missing its same-revision wait"):
                VIEW.project_by_id(query, ITEM_A, SCHEMA)

            for _ in range(2):  # an uncertain wait write retries the exact immutable message
                append(wait_id, wait, [blocked_id])
            with self.assertRaises(Denied):
                append(wait_id, {**wait, "body": '{"kind":"outside_fact"}'}, [blocked_id])
            result = VIEW.project_by_id(query, ITEM_A, SCHEMA)
            self.assertEqual(result["item"]["wait"], {"kind": "code_change"})

            append(transition_id, transition, [wait_id])
            with self.assertRaisesRegex(VIEW.ConversionError, "missing its immediate completion"):
                VIEW.project_by_id(query, ITEM_A, SCHEMA)
            for _ in range(2):  # an uncertain receipt write retries the exact immutable message
                append(completion_id, completion, [transition_id])
            with self.assertRaises(Denied):
                append(completion_id, {**completion, "reason": "Changed content"},
                       [transition_id])
            result = VIEW.project_by_id(query, ITEM_A, SCHEMA)
            self.assertEqual(result["item"]["status"], "dropped")
            self.assertEqual(result["item"]["rev"], 3)
            self.assertEqual(result["lineage"]["edges"], [])
            page = query_queue(store, "work", "role:worker", query={
                "scope": {"field": "body.item", "value": ITEM_A},
                "select": ["seq", "queue", "id", "author", "removed", "message"],
                "limit": 10,
            })
            self.assertEqual(len(page["rows"]), 5)
            self.assertEqual({row["id"] for row in page["rows"]},
                             {seed_id, blocked_id, wait_id, transition_id, completion_id})


class PageRules(unittest.TestCase):
    def test_cli_arguments_and_errors_are_bounded(self):
        for args in (["sample", "--pages", "0"],
                     ["sample", "--pages",
                      str(sys.maxsize // VIEW.MAX_QUERY_PAGES_PER_BUDGET + 1)],
                     ["sample", "--pages", "nope"], ["sample", "--item", "invalid"],
                     ["sample", "--catalog", "--item", "invalid"],
                     ["sample", "--catalog", "--pages", "0"],
                     ["sample", "--catalog", "--item", ITEM_A, "--pages", "65"],
                     ["sample", "--status", "invalid"],
                     ["sample", "--item", ITEM_A, "--pages", "1"],
                     ["sample", "--item", ITEM_A, "--status", "open"],
                     ["sample", "--catalog", "--item", ITEM_A, "--status", "open"],
                     ["sample", "--catalog", "--item", ITEM_A, "--deliveries"],
                     ["sample", "--catalog", "--status", "open"],
                     ["sample", "--catalog", "--deliveries"],
                     ["sample", "--object-wait-liveness"],
                     ["sample", "--object-wait-liveness", "--item", ITEM_A, "--catalog"],
                     ["sample", "--object-wait-liveness", "--item", ITEM_A, "--status", "open"],
                     ["sample", "--object-wait-liveness", "--item", ITEM_A, "--deliveries"],
                     ["sample", "--object-wait-liveness", "--item", ITEM_A, "--pages", "1"],
                     ["sample", "--object-wait-liveness", "--item", ITEM_A,
                      "--deliveries", "--deliveries-for", "role:worker"],
                     ["sample", "--item", ITEM_A, "--deliveries-for", "role:worker"],
                     ["sample", "--deliveries-for", "role:worker"],
                     ["sample", "--item", ITEM_A, "--deliveries",
                      "--deliveries-for", "operator"],
                     ["sample", "--item", ITEM_A, "--deliveries",
                      "--deliveries-for", "not a principal"],
                     ["sample", "--catalog", "--item", ITEM_A, "--deliveries",
                      "--deliveries-for", "role:worker"],
                     ["sample", "--catalog", "--deliveries-for", "role:worker"],
                     [], ["sAMPLE"]):
            with self.subTest(args=args), patch.object(
                    VIEW, "read_global_messages",
                    side_effect=AssertionError("history query")) as read_history:
                stderr = io.StringIO()
                with contextlib.redirect_stderr(stderr):
                    code = VIEW.main(args)
                self.assertEqual(code, 1)
                self.assertIn("work_view:", stderr.getvalue())
                self.assertLessEqual(len(stderr.getvalue()), 1024)
                read_history.assert_not_called()

    def test_wait_results_rejects_repeated_item_before_queue_access(self):
        output, errors = io.StringIO(), io.StringIO()
        with (
            patch.object(VIEW, "declaration", side_effect=AssertionError("queue setup")) as declaration,
            patch.object(VIEW, "query_queue", side_effect=AssertionError("queue read")) as query,
            contextlib.redirect_stdout(output),
            contextlib.redirect_stderr(errors),
        ):
            code = VIEW.main(["sample", "--item", ITEM_A, "--wait-results",
                              "--item", ITEM_B])
        self.assertEqual(code, 1)
        self.assertEqual(output.getvalue(), "")
        self.assertIn("work_view: --wait-results accepts only one --item", errors.getvalue())
        declaration.assert_not_called()
        query.assert_not_called()

        # Parsing retains the last value; mode-specific validation enforces
        # the zero-or-one contract where a view selects one exact item.
        parsed = VIEW.parser().parse_args(["sample", "--item", ITEM_A, "--item", ITEM_B])
        self.assertEqual(parsed.item, ITEM_B)

    def test_catalog_modes_reject_repeated_item_before_queue_access(self):
        for mode in ("--catalog", "--catalog-summary"):
            with self.subTest(mode=mode):
                output, errors = io.StringIO(), io.StringIO()
                with (
                    patch.object(VIEW, "declaration",
                                 side_effect=AssertionError("queue setup")) as declaration,
                    patch.object(VIEW, "query_queue",
                                 side_effect=AssertionError("queue read")) as query,
                    contextlib.redirect_stdout(output),
                    contextlib.redirect_stderr(errors),
                ):
                    code = VIEW.main(["sample", mode, "--item", ITEM_A,
                                      "--item", ITEM_B])
                self.assertEqual(code, 1)
                self.assertEqual(output.getvalue(), "")
                self.assertIn(f"work_view: {mode} accepts only one --item",
                              errors.getvalue())
                declaration.assert_not_called()
                query.assert_not_called()

    def test_other_exact_item_views_reject_repeated_item_before_queue_access(self):
        cases = (
            ("--open-requests", ("--open-requests",)),
            ("--thread-audit", ("--thread-audit",)),
            ("--object-wait-liveness", ("--object-wait-liveness",)),
            ("--object-wait-resolution-plan", ("--object-wait-resolution-plan",)),
            ("--outside-fact-liveness", ("--outside-fact-liveness",)),
            ("--outside-fact-resolution-plan", ("--outside-fact-resolution-plan",)),
            ("--code-change-resolution-plan",
             ("--code-change-resolution-plan", "--current-snapshot", "a" * 64)),
            ("--deliveries-for", ("--deliveries", "--deliveries-for", "role:worker")),
            ("--delivery-audit", ("--deliveries", "--delivery-audit")),
            ("--deliveries", ("--deliveries",)),
        )
        for expected_mode, options in cases:
            with self.subTest(mode=expected_mode):
                output, errors = io.StringIO(), io.StringIO()
                with (
                    patch.object(VIEW, "declaration",
                                 side_effect=AssertionError("queue setup")) as declaration,
                    patch.object(VIEW, "query_queue",
                                 side_effect=AssertionError("queue read")) as query,
                    contextlib.redirect_stdout(output),
                    contextlib.redirect_stderr(errors),
                ):
                    code = VIEW.main(["sample", "--item", ITEM_A, *options,
                                      "--item", ITEM_B])
                self.assertEqual(code, 1)
                self.assertEqual(output.getvalue(), "")
                self.assertIn("accepts only one --item", errors.getvalue())
                declaration.assert_not_called()
                query.assert_not_called()

    def test_exact_value_selector_repeats_reject_before_parser_setup(self):
        cases = (
            ("--current-snapshot", ["--item", ITEM_A, "--code-change-resolution-plan",
                                    "--current-snapshot", "a" * 64,
                                    "--current-snapshot=" + "b" * 64]),
            ("--open-request-result", ["--open-request-result", "1" * 32,
                                       "--open-request-res", "2" * 32]),
            ("--deliveries-for", ["--item", ITEM_A, "--deliveries",
                                   "--deliveries-for=role:worker",
                                   "--deliveries-f", "role:operator"]),
            ("--change-cursor", ["--changes", "--change-cursor", "one",
                                  "--change-cursor=two"]),
            ("--limit", ["--changes", "--limit", "1", "--limit=2"]),
        )
        for selector, options in cases:
            with self.subTest(selector=selector):
                output, errors = io.StringIO(), io.StringIO()
                with (
                    patch.object(VIEW, "declaration",
                                 side_effect=AssertionError("queue setup")) as declaration,
                    patch.object(VIEW, "query_queue",
                                 side_effect=AssertionError("queue read")) as query,
                    contextlib.redirect_stdout(output),
                    contextlib.redirect_stderr(errors),
                ):
                    code = VIEW.main(["sample", *options])
                self.assertEqual(code, 1)
                self.assertEqual(output.getvalue(), "")
                self.assertIn(f"{selector} may only be specified once", errors.getvalue())
                declaration.assert_not_called()
                query.assert_not_called()

    def test_exact_value_selectors_accept_one_occurrence(self):
        with patch.object(VIEW, "status_choices", return_value=("open", "doing")):
            parser = VIEW.parser()
        snapshot = parser.parse_args([
            "sample", "--code-change-resolution-plan", "--current-s", "a" * 64])
        request = parser.parse_args(["sample", "--open-request-res", "1" * 32])
        target = parser.parse_args([
            "sample", "--item", ITEM_A, "--deliveries", "--deliveries-f", "role:worker"])
        changes = parser.parse_args([
            "sample", "--changes", "--change-cursor", "token", "--limit", "2"])
        self.assertEqual(snapshot.current_snapshot, "a" * 64)
        self.assertEqual(request.open_request_result, "1" * 32)
        self.assertEqual(target.deliveries_for, "role:worker")
        self.assertTrue(changes.changes)
        self.assertEqual(changes.change_cursor, "token")
        self.assertEqual(changes.limit, 2)

    def test_changes_mode_conflicts_fail_before_queue_access(self):
        cases = (
            (["--changes", "--item", ITEM_A], "cannot be combined"),
            (["--change-cursor", "token"], "requires --changes"),
            (["--limit", "1"], "requires --changes"),
        )
        for options, message in cases:
            with self.subTest(options=options):
                output, errors = io.StringIO(), io.StringIO()
                with (
                    patch.object(VIEW, "declaration",
                                 side_effect=AssertionError("queue setup")) as declaration,
                    patch.object(VIEW, "query_queue",
                                 side_effect=AssertionError("queue read")) as query,
                    contextlib.redirect_stdout(output),
                    contextlib.redirect_stderr(errors),
                ):
                    code = VIEW.main(["sample", *options])
                self.assertEqual(code, 1)
                self.assertEqual(output.getvalue(), "")
                self.assertIn(message, errors.getvalue())
                declaration.assert_not_called()
                query.assert_not_called()

    def _broken_predecessor_store(self, root):
        """Build a work queue with two independently broken threads and one valid thread."""
        store = QueueStore(Path(root), parse_queues(QUEUES))
        store.append("work", {"kind": "item", "item": ITEM_A, "rev": 1,
                              "title": "Broken A", "status": "open"},
                     "role:worker", id="11" * 16)
        store.append("work", {"kind": "item", "item": ITEM_B, "rev": 1,
                              "title": "Broken B", "status": "open"},
                     "role:worker", id="22" * 16)
        store.append("work", {"kind": "item", "item": ITEM_C, "rev": 1,
                              "title": "Valid C", "status": "open"},
                     "role:worker", id="33" * 16)
        # Each broken thread points at a different existing-but-wrong predecessor,
        # so the two replay failures are independent of each other.
        store.append("work", {"kind": "transition", "item": ITEM_A, "rev": 2,
                              "title": "Broken A", "status": "doing",
                              "holder": "role:worker"},
                     "role:worker", id="44" * 16, refs=["22" * 16])
        store.append("work", {"kind": "transition", "item": ITEM_B, "rev": 2,
                              "title": "Broken B", "status": "doing",
                              "holder": "role:worker"},
                     "role:worker", id="55" * 16, refs=["33" * 16])
        store.append("work", {"kind": "transition", "item": ITEM_C, "rev": 2,
                              "title": "Valid C", "status": "doing",
                              "holder": "role:worker"},
                     "role:worker", id="66" * 16, refs=["33" * 16])
        return store

    def _integrity_queue_query(self, store):
        return lambda request: query_queue(
            store, request["queue"], "operator",
            query=request["query"], cursor=request.get("cursor"))

    def test_changes_integrity_audit_requires_changes(self):
        for options, message in ((["--integrity-audit"], "requires --changes"),
                                 (["--changes", "--integrity-audit",
                                   "--item", ITEM_A], "cannot be combined")):
            with self.subTest(options=options):
                output, errors = io.StringIO(), io.StringIO()
                with (
                    patch.object(VIEW, "declaration",
                                 side_effect=AssertionError("queue setup")) as declaration,
                    patch.object(VIEW, "query_queue",
                                 side_effect=AssertionError("queue read")) as query,
                    contextlib.redirect_stdout(output),
                    contextlib.redirect_stderr(errors),
                ):
                    code = VIEW.main(["sample", *options])
                self.assertEqual(code, 1)
                self.assertEqual(output.getvalue(), "")
                self.assertIn(message, errors.getvalue())
                declaration.assert_not_called()
                query.assert_not_called()

    def test_changes_integrity_audit_collects_per_item_failures(self):
        with tempfile.TemporaryDirectory() as root:
            store = self._broken_predecessor_store(root)
            queue_query = self._integrity_queue_query(store)
            # The default view still fails closed on the first broken thread.
            with self.assertRaisesRegex(VIEW.ConversionError, "refs do not follow"):
                VIEW.changes_page(queue_query, SCHEMA, limit=25)
            report = VIEW.changes_integrity_audit(queue_query, SCHEMA, limit=25)
            self.assertEqual(report["coverage"], "bounded_window_page_only")
            self.assertFalse(report["source_coverage_proved"])
            self.assertNotIn("consistent", json.dumps(report))
            self.assertEqual(sorted(report["checked"]), sorted([ITEM_A, ITEM_B, ITEM_C]))
            self.assertEqual(report["validated"], [ITEM_C])
            self.assertEqual(sorted(entry["item"] for entry in report["failed"]),
                             sorted([ITEM_A, ITEM_B]))
            for entry in report["failed"]:
                self.assertIn("thread validation failure", entry["error"])
                self.assertNotIn("corrupt", json.dumps(entry).lower())
                self.assertLessEqual(len(entry["error"]), 600 + len("thread validation failure: ..."))
            self.assertTrue(report["window_complete"])
            self.assertFalse(report["has_more"])
            self.assertIsNotNone(report["next_cursor"])
            self.assertIn("next_cursor", report)

    def test_changes_integrity_audit_collects_item_query_denial_but_refuses_stale_cursor(self):
        with tempfile.TemporaryDirectory() as root:
            store = self._broken_predecessor_store(root)
            base_query = self._integrity_queue_query(store)

            def deny_one_item(request):
                query = request.get("query", {}) if isinstance(request, dict) else {}
                if (isinstance(request, dict) and request.get("queue") == VIEW.QUEUE
                        and query.get("scope") == {"field": "body.item", "value": ITEM_B}
                        and query.get("limit") == VIEW.MAX_ROWS):
                    raise VIEW.Denied("item query unavailable")
                return base_query(request)

            report = VIEW.changes_integrity_audit(deny_one_item, SCHEMA, limit=25)
            self.assertEqual(sorted(report["checked"]), sorted([ITEM_A, ITEM_B, ITEM_C]))
            self.assertEqual(report["validated"], [ITEM_C])
            failures = {entry["item"]: entry["error"] for entry in report["failed"]}
            self.assertEqual(set(failures), {ITEM_A, ITEM_B})
            self.assertIn("thread validation failure", failures[ITEM_B])
            self.assertIn("item query unavailable", failures[ITEM_B])
            self.assertTrue(report["window_complete"])
            self.assertFalse(report["has_more"])
            self.assertIsNotNone(report["next_cursor"])

        def deny(_request):
            raise VIEW.Denied("stale continuation")

        fenced = VIEW._changes_fenced_query(
            deny, fence=6, pinned_generation="a" * 32 + ":1",
            pinned_view_at="2026-12-10T12:00:00+00:00")
        request = {"queue": VIEW.QUEUE,
                   "query": {"where": {"op": "le", "field": "seq", "value": 6},
                             "select": ["seq"], "limit": 1}}
        with self.assertRaises(VIEW._ChangesItemQueryError):
            fenced(request)
        with self.assertRaises(VIEW._ChangesFenceError):
            fenced({**request, "cursor": "stale-token"})

    def test_changes_integrity_audit_resumes_across_small_pages_without_mutation(self):
        with tempfile.TemporaryDirectory() as root:
            store = self._broken_predecessor_store(root)
            queue_query = self._integrity_queue_query(store)
            head_before = store._stored_head("work")
            first = VIEW.changes_integrity_audit(queue_query, SCHEMA, limit=2)
            self.assertFalse(first["window_complete"])
            self.assertTrue(first["has_more"])
            self.assertEqual(first["validated"], [ITEM_C])
            self.assertEqual([entry["item"] for entry in first["failed"]], [ITEM_B])
            second = VIEW.changes_integrity_audit(
                queue_query, SCHEMA, cursor=first["next_cursor"], limit=2)
            self.assertFalse(second["window_complete"])
            self.assertTrue(second["has_more"])
            self.assertEqual(second["validated"], [])
            self.assertEqual([entry["item"] for entry in second["failed"]], [ITEM_A])
            third = VIEW.changes_integrity_audit(
                queue_query, SCHEMA, cursor=second["next_cursor"], limit=2)
            self.assertTrue(third["window_complete"])
            self.assertFalse(third["has_more"])
            self.assertEqual(third["checked"], [])
            self.assertEqual(third["validated"], [])
            self.assertEqual(third["failed"], [])
            seen_checked = first["checked"] + second["checked"] + third["checked"]
            self.assertEqual(sorted(seen_checked), sorted([ITEM_A, ITEM_B, ITEM_C]))
            seen_failed = [entry["item"] for entry in first["failed"] + second["failed"]]
            self.assertEqual(sorted(seen_failed), sorted([ITEM_A, ITEM_B]))
            # Resuming with a different limit fails closed instead of resuming.
            with self.assertRaisesRegex(VIEW.ConversionError, "limit does not match"):
                VIEW.changes_integrity_audit(
                    queue_query, SCHEMA, cursor=first["next_cursor"], limit=3)
            # The audit is read-only: no operator delivery facts and no queue mutation.
            self.assertEqual(store._stored_head("work"), head_before)
            for seq in range(1, head_before + 1):
                self.assertFalse(store.delivered("work", seq, "operator"))

    def test_changes_integrity_audit_cli_reports_page_local_ids_without_mutation(self):
        with tempfile.TemporaryDirectory() as root:
            store = self._broken_predecessor_store(root)
            project = SimpleNamespace(
                kernel_queues=store, snapshots=SimpleNamespace(binding=lambda _: None))
            head_before = store._stored_head("work")
            output, errors = io.StringIO(), io.StringIO()
            with (patch.dict(os.environ, {"MIZU_CONFIG": str(Path(root) / "config.toml")}),
                  patch.object(sys, "path", [str(VIEW_SCRIPT.parent), *sys.path]),
                  patch("mizu.config.load", return_value=object()),
                  patch("mizu.project.Project", return_value=project),
                  patch.object(QueueStore, "read",
                               side_effect=AssertionError("consuming read")),
                  patch.object(QueueStore, "append",
                               side_effect=AssertionError("queue write")),
                  contextlib.redirect_stdout(output),
                  contextlib.redirect_stderr(errors)):
                code = VIEW.main(["sample", "--changes", "--integrity-audit",
                                  "--limit", "25"])
            self.assertEqual(code, 0, errors.getvalue())
            self.assertEqual(errors.getvalue(), "")
            rendered = json.loads(output.getvalue())
            self.assertEqual(rendered["project"], "sample")
            report = rendered["changes_integrity_audit"]
            self.assertEqual(sorted(report["checked"]), sorted([ITEM_A, ITEM_B, ITEM_C]))
            self.assertEqual(report["validated"], [ITEM_C])
            self.assertEqual(sorted(entry["item"] for entry in report["failed"]),
                             sorted([ITEM_A, ITEM_B]))
            self.assertFalse(report["source_coverage_proved"])
            self.assertTrue(report["window_complete"])
            self.assertIn("next_cursor", report)
            self.assertNotIn("items", report)
            self.assertEqual(store._stored_head("work"), head_before)
            for seq in range(1, head_before + 1):
                self.assertFalse(store.delivered("work", seq, "operator"))

    def test_repeated_item_preflight_recognizes_argparse_long_option_prefixes(self):
        cases = (
            ("--catalog-summary", ["--catalog-s", "--item", ITEM_A, "--item", ITEM_B]),
            ("--catalog-summary", ["--catalog-summary", "--ite", ITEM_A,
                                   "--item", ITEM_B]),
            ("--catalog-summary", ["--catalog-s", "--ite", ITEM_A, "--ite", ITEM_B]),
        )
        for expected_mode, options in cases:
            with self.subTest(options=options):
                output, errors = io.StringIO(), io.StringIO()
                with (
                    patch.object(VIEW, "declaration",
                                 side_effect=AssertionError("queue setup")) as declaration,
                    patch.object(VIEW, "query_queue",
                                 side_effect=AssertionError("queue read")) as query,
                    contextlib.redirect_stdout(output),
                    contextlib.redirect_stderr(errors),
                ):
                    code = VIEW.main(["sample", *options])
                self.assertEqual(code, 1)
                self.assertEqual(output.getvalue(), "")
                self.assertIn(f"{expected_mode} accepts only one --item", errors.getvalue())
                declaration.assert_not_called()
                query.assert_not_called()

    def test_catalog_and_item_long_option_prefixes_remain_valid_for_one_item(self):
        with patch.object(VIEW, "status_choices", return_value=("open", "doing")):
            args = VIEW.parser().parse_args(["sample", "--catalog-s", "--ite", ITEM_A])
        self.assertTrue(args.catalog_summary)
        self.assertEqual(args.item, ITEM_A)
        self.assertEqual(args._item_occurrences, 1)

    def test_cli_object_wait_resolution_plan_refuses_argument_conflicts(self):
        flag = "--object-wait-resolution-plan"
        conflicts = (("--catalog",), ("--status", "open"), ("--deliveries",),
                     ("--deliveries", "--deliveries-for", "role:worker"),
                     ("--pages", "64"), ("--object-wait-liveness",))
        cases = [([], "requires --item"), *(
            (["--item", ITEM_A, *conflict], "cannot be combined") for conflict in conflicts)]
        for args, message in cases:
            with self.subTest(args=args), patch.object(VIEW, "declaration") as declaration:
                output, errors = io.StringIO(), io.StringIO()
                with contextlib.redirect_stdout(output), contextlib.redirect_stderr(errors):
                    self.assertEqual(VIEW.main(["sample", flag, *args]), 1)
                self.assertEqual(output.getvalue(), "")
                self.assertIn(f"work_view: {flag} {message}", errors.getvalue())
                declaration.assert_not_called()

    def test_status_filter_runs_after_full_replay_and_preserves_default_output(self):
        rows = [
            row("item", ITEM_A, 1, 1, author="role:worker"),
            row("item", ITEM_B, 1, 2, author="role:worker"),
            row("transition", ITEM_B, 2, 3, status="blocked", holder="role:worker",
                author="role:worker"),
            row("wait", ITEM_B, 2, 4, status="blocked", body='{"kind":"code_change"}',
                author="role:worker"),
        ]
        projected = VIEW.project(rows, SCHEMA)
        output, errors = io.StringIO(), io.StringIO()
        with (patch.object(VIEW, "read_global_messages", return_value=rows),
              contextlib.redirect_stdout(output), contextlib.redirect_stderr(errors)):
            self.assertEqual(VIEW.main(["sample", "--status", "blocked"]), 0)
        self.assertEqual(json.loads(output.getvalue()), {
            "project": "sample",
            "items": [item for item in projected if item["status"] == "blocked"],
            "coverage": "replayed_work_items_only",
            "source_coverage_proved": False,
            "replay_page_budget": VIEW.MAX_PAGES})
        self.assertEqual(errors.getvalue(), "")

        output = io.StringIO()
        with (patch.object(VIEW, "read_global_messages", return_value=rows),
              contextlib.redirect_stdout(output), contextlib.redirect_stderr(io.StringIO())):
            self.assertEqual(VIEW.main(["sample"]), 0)
        self.assertEqual(output.getvalue(), json.dumps(
            {"project": "sample", "items": projected,
             "coverage": "replayed_work_items_only",
             "source_coverage_proved": False,
             "replay_page_budget": VIEW.MAX_PAGES},
            ensure_ascii=True, sort_keys=True, allow_nan=False) + "\n")
        self.assertEqual(VIEW.parser().parse_args(["sample", "--status", "continued"]).status,
                         "continued")

        malformed = row("unknown", "wi_" + "c" * 32, 1, 5,
                        status="blocked", author="role:worker")
        output, errors = io.StringIO(), io.StringIO()
        with (patch.object(VIEW, "read_global_messages", return_value=[*rows, malformed]),
              contextlib.redirect_stdout(output), contextlib.redirect_stderr(errors)):
            self.assertEqual(VIEW.main(["sample", "--status", "open"]), 1)
        self.assertEqual(output.getvalue(), "")
        self.assertIn("work_view:", errors.getvalue())

    def test_global_history_uses_non_consuming_query_without_delivery(self):
        with tempfile.TemporaryDirectory() as root:
            store = QueueStore(Path(root), parse_queues(QUEUES))
            store.append("work", {"kind": "item", "item": ITEM_A, "rev": 1,
                                   "title": "Indexed", "status": "open"},
                         "role:worker", id="1" * 32)
            store.append("work", {"kind": "item", "item": ITEM_B, "rev": 1,
                                   "title": "Unselected", "status": "open"},
                         "role:worker", id="2" * 32)
            store.append("work", {"kind": "transition", "item": ITEM_B, "rev": 2,
                                   "title": "Unselected", "status": "doing",
                                   "holder": "role:worker"},
                         "role:worker", id="3" * 32, refs=["2" * 32])
            work_head = store._stored_head("work")
            project = SimpleNamespace(
                kernel_queues=store, snapshots=SimpleNamespace(binding=lambda _: None))
            expected_rows = []
            for seq, identifier, body, refs in (
                (1, "1" * 32,
                 {"kind": "item", "item": ITEM_A, "rev": 1,
                  "title": "Indexed", "status": "open"}, []),
                (2, "2" * 32,
                 {"kind": "item", "item": ITEM_B, "rev": 1,
                  "title": "Unselected", "status": "open"}, []),
                (3, "3" * 32,
                 {"kind": "transition", "item": ITEM_B, "rev": 2,
                  "title": "Unselected", "status": "doing",
                  "holder": "role:worker"}, ["2" * 32]),
            ):
                message = store.message(identifier, "operator")
                expected_rows.append({
                    "seq": seq, "id": identifier, "queue": "work",
                    "author": "role:worker", "at": message["at"],
                    "removed": False, "body": body, "refs": refs,
                })
            expected = VIEW.project(expected_rows, SCHEMA)
            self.assertEqual([(item["item"], item["status"]) for item in expected],
                             [(ITEM_A, "open"), (ITEM_B, "doing")])

            for argv, wanted in ((["sample"], expected),
                                 (["sample", "--status", "doing"],
                                  [item for item in expected if item["status"] == "doing"]),
                                 (["sample", "--status", "open"],
                                  [item for item in expected if item["status"] == "open"])):
                output, errors = io.StringIO(), io.StringIO()
                with (patch.dict(os.environ, {"MIZU_CONFIG": str(Path(root) / "config.toml")}),
                      patch("mizu.config.load", return_value=object()),
                      patch("mizu.project.Project", return_value=project),
                      patch.object(QueueStore, "read",
                                   side_effect=AssertionError("consuming read")),
                      patch.object(QueueStore, "append",
                                   side_effect=AssertionError("queue write")),
                      contextlib.redirect_stdout(output),
                      contextlib.redirect_stderr(errors)):
                    self.assertEqual(VIEW.main(argv), 0, errors.getvalue())
                rendered = json.loads(output.getvalue())
                expected_output = {
                    "project": "sample", "items": wanted,
                    "coverage": "replayed_work_items_only",
                    "source_coverage_proved": False,
                    "replay_page_budget": VIEW.MAX_PAGES}
                self.assertEqual(rendered, expected_output)
                self.assertEqual(output.getvalue(), json.dumps(
                    expected_output,
                    ensure_ascii=True, sort_keys=True, allow_nan=False) + "\n")
                self.assertEqual(errors.getvalue(), "")
            self.assertFalse(store.delivered("work", 1, "operator"))
            self.assertFalse(store.delivered("work", 2, "operator"))
            self.assertFalse(store.delivered("work", 3, "operator"))
            self.assertEqual(store._stored_head("work"), work_head)
            self.assertEqual(VIEW.MAX_QUERY_PAGES_PER_BUDGET, VIEW.PAGE_LIMIT)
            self.assertEqual(VIEW.PAGE_LIMIT, 512)
            self.assertEqual(VIEW.PAGE_LIMIT // VIEW.MAX_ROWS, 8)

    def test_global_query_pages_bound_rows_and_fail_closed(self):
        stamp = "2026-01-01T00:00:00+00:00"
        body = {"kind": "item", "item": ITEM_A, "rev": 1,
                "title": "Title", "status": "open"}

        def query_row(seq, ident="1" * 32, **overrides):
            row = {"seq": seq, "queue": "work", "id": ident,
                   "author": "role:worker", "at": event_time(seq),
                   "removed": False, "message": {"body": dict(body), "refs": []}}
            row.update(overrides)
            return row

        def final(*rows):
            return {"rows": list(rows), "view_at": stamp, "next": None,
                    "pending": False, "more": False}

        def continued(cursor, *rows):
            return {"rows": list(rows), "view_at": stamp, "next": cursor,
                    "pending": True, "more": None}

        # Empty progress is still bounded by one request per budgeted row.
        calls = []
        def endless(args):
            calls.append(args.get("cursor"))
            return continued(f"cursor-{len(calls)}")
        with self.assertRaisesRegex(VIEW.ConversionError, "work queue exceeds 1 pages"):
            VIEW.read_global_messages(endless, 1)
        self.assertEqual(len(calls), VIEW.MAX_QUERY_PAGES_PER_BUDGET)
        self.assertEqual(calls[0], None)
        calls.clear()
        larger_budget = 65
        with self.assertRaisesRegex(VIEW.ConversionError, "work queue exceeds 65 pages"):
            VIEW.read_global_messages(endless, larger_budget)
        self.assertEqual(len(calls), larger_budget * VIEW.MAX_QUERY_PAGES_PER_BUDGET)

        # Stable view, cursor chain and exhausted-page checks fail closed.
        good = query_row(1)
        pending = continued("next-page", good)
        cases = (
            ("malformed page", [{"rows": {}, "view_at": stamp, "next": None,
                                 "pending": False, "more": False}], "malformed work query page"),
            ("too many rows", [final(*([good] * (VIEW.MAX_ROWS + 1)))], "malformed work query page"),
            ("changed stamp", [pending, {**final(good), "view_at": event_time(0)}], "view_at"),
            ("bad continuation", [pending, pending], "continuation"),
            ("final pending", [{**final(good), "pending": True}], "not exhausted"),
            ("removed", [final({**good, "removed": True, "message": None})], "removed, null"),
            ("null", [final({**good, "message": None})], "removed, null"),
            ("bad refs", [final({**good, "message": {"body": dict(body), "refs": ["nope"]}})],
             "malformed work query message refs"),
            ("bad sequence", [final({**good, "seq": True})],
             "queue row 0 has an invalid sequence"),
            ("missing author", [final({**good, "author": None})],
             "queue row 0 has no authenticated author"),
            ("duplicate", [final(good, good)], "duplicate work query sequence"),
        )
        for label, pages, message in cases:
            with self.subTest(label=label):
                remaining = iter(pages)
                with self.assertRaisesRegex(VIEW.ConversionError, message):
                    VIEW.read_global_messages(lambda _: next(remaining), 1)
        # Cursor-chain and truncation checks fail closed at the row layer.
        with self.assertRaisesRegex(VIEW.ConversionError, "broken work query cursor chain"):
            list(VIEW._query_result_rows([(None, final(good)), (None, final(good))], 8,
                                                  limit_message="work queue exceeds 1 pages"))
        with self.assertRaisesRegex(VIEW.ConversionError, "incomplete"):
            list(VIEW._query_result_rows([(None, pending)], 8,
                                                  limit_message="work queue exceeds 1 pages"))

        # Rows arrive newest-first and replay oldest-first; output stays ordered.
        first, second = query_row(1), query_row(2, ident="2" * 32)
        newest_first = {"rows": [second, first], "view_at": stamp, "next": None,
                        "pending": False, "more": False}
        rows = VIEW.read_global_messages(lambda _: newest_first, 1)
        self.assertEqual([row["seq"] for row in rows], [1, 2])
        self.assertEqual([row["id"] for row in rows], ["1" * 32, "2" * 32])

        # One budget page preserves the existing 512-row coverage; the next
        # row refuses rather than returning a partial history.
        def paged(total):
            ordered = [query_row(seq, ident=f"{seq:032x}")
                       for seq in range(total, 0, -1)]
            calls = []

            def query(args):
                offset = len(calls) * VIEW.MAX_ROWS
                batch = ordered[offset:offset + VIEW.MAX_ROWS]
                more = offset + VIEW.MAX_ROWS < total
                cursor = f"cursor-{len(calls) + 1}" if more else None
                calls.append(args.get("cursor"))
                return {"rows": batch, "view_at": stamp, "next": cursor,
                        "pending": more, "more": None if more else False}

            return query, calls

        query, calls = paged(VIEW.PAGE_LIMIT)
        self.assertEqual(len(VIEW.read_global_messages(query, 1)), VIEW.PAGE_LIMIT)
        self.assertEqual(len(calls), VIEW.PAGE_LIMIT // VIEW.MAX_ROWS)
        query, calls = paged(VIEW.PAGE_LIMIT + 1)
        with self.assertRaisesRegex(VIEW.ConversionError, "work queue exceeds 1 pages"):
            VIEW.read_global_messages(query, 1)
        self.assertEqual(len(calls), VIEW.PAGE_LIMIT // VIEW.MAX_ROWS + 1)

    def test_global_query_row_budget_survives_byte_limited_pages(self):
        with tempfile.TemporaryDirectory() as root:
            store = QueueStore(Path(root), parse_queues(QUEUES))
            payload = "d" * 8000

            def append_items(first, last):
                for number in range(first, last + 1):
                    item = f"wi_{number:032x}"
                    store.append("work", {
                        "kind": "item", "item": item, "rev": 1,
                        "title": "t" * 200, "status": "open", "body": payload,
                    }, "role:worker", id=f"{number:032x}", refs=[])

            sample = {"kind": "item", "item": f"wi_{1:032x}", "rev": 1,
                      "title": "t" * 200, "status": "open", "body": payload}
            self.assertGreaterEqual(len(canonical(sample)), 8000)
            append_items(1, 300)
            initial_head = store._stored_head("work")
            query_sizes = []

            def query(args):
                page = query_queue(store, args["queue"], "operator",
                                   query=args["query"], cursor=args.get("cursor"))
                query_sizes.append(len(page["rows"]))
                return page

            rows = VIEW.read_global_messages(query, 1)
            self.assertEqual(len(rows), 300)
            self.assertEqual((rows[0]["seq"], rows[-1]["seq"]), (1, 300))
            self.assertEqual(len(VIEW.project(rows, SCHEMA)), 300)
            self.assertGreater(len(query_sizes), VIEW.PAGE_LIMIT // VIEW.MAX_ROWS)
            self.assertLess(max(query_sizes), VIEW.MAX_ROWS)
            self.assertEqual(store._stored_head("work"), initial_head)
            self.assertFalse(store.delivered("work", 1, "operator"))
            self.assertFalse(store.delivered("work", 300, "operator"))

            append_items(301, VIEW.PAGE_LIMIT + 1)
            overflow_head = store._stored_head("work")
            query_sizes.clear()
            with self.assertRaisesRegex(VIEW.ConversionError, "work queue exceeds 1 pages"):
                VIEW.read_global_messages(query, 1)
            self.assertGreater(len(query_sizes), VIEW.PAGE_LIMIT // VIEW.MAX_ROWS)
            self.assertEqual(store._stored_head("work"), overflow_head)
            self.assertFalse(store.delivered("work", 1, "operator"))
            self.assertFalse(store.delivered("work", VIEW.PAGE_LIMIT + 1, "operator"))

    def test_catalog_mode_uses_indexed_evidence_without_global_scan_or_delivery(self):
        with tempfile.TemporaryDirectory() as root:
            store = QueueStore(Path(root), parse_queues(QUEUES))

            def query_for(actor):
                return lambda args: query_queue(
                    store, args["queue"], actor, query=args["query"],
                    cursor=args.get("cursor"))

            def message_for(actor):
                def lookup(identifier):
                    try:
                        return store.message(identifier, actor)
                    except Denied as exc:
                        if exc.args == (f"No message {identifier}",):
                            return None
                        raise
                return lookup

            source_row = row("item", ITEM_A, 1, 1, title="Indexed")
            request = {key: source_row[key] for key in ("queue", "id", "refs", "body")}
            chunks, candidate, seed = WORK_CATALOG.activation_writes(
                query_for("role:worker"), request, SCHEMA,
                message_lookup=message_for("role:worker"))
            for write in (*chunks, candidate, seed):
                store.append(write["queue"], write["body"], "role:worker",
                             id=write["id"], refs=write["refs"])
            dangling_seed = "f" * 32
            dangling_id = WORK_CATALOG.catalog_id(ITEM_B, dangling_seed)
            store.append(WORK_CATALOG.QUEUE,
                         {"kind": "active", "item": ITEM_B, "seed_event": dangling_seed},
                         "role:worker", id=dangling_id, refs=[])
            work_head = store._stored_head("work")
            catalog_head = store._stored_head(WORK_CATALOG.QUEUE)

            project = SimpleNamespace(
                kernel_queues=store, snapshots=SimpleNamespace(binding=lambda _: None))
            observed = []
            actual_query = VIEW.query_queue

            def observe_query(*args, **kwargs):
                observed.append((args[1], kwargs.get("query")))
                return actual_query(*args, **kwargs)

            output, errors = io.StringIO(), io.StringIO()
            with (patch.dict(os.environ, {"MIZU_CONFIG": str(Path(root) / "config.toml")}),
                  patch("mizu.config.load", return_value=object()),
                  patch("mizu.project.Project", return_value=project),
                  patch.object(VIEW, "query_queue", side_effect=observe_query),
                  patch.object(VIEW, "read_global_messages", side_effect=AssertionError("global scan")),
                  contextlib.redirect_stdout(output),
                  contextlib.redirect_stderr(errors)):
                self.assertEqual(VIEW.main(["sample", "--catalog"]), 0, errors.getvalue())

            rendered = json.loads(output.getvalue())
            self.assertEqual(rendered["project"], "sample")
            self.assertEqual(rendered["catalog_scope"], "indexed_candidate_evidence_only")
            self.assertFalse(rendered["source_coverage_proved"])
            catalog = rendered["catalog"]
            self.assertIsNone(catalog["item_filter"])
            self.assertTrue(catalog["coverage_incomplete"])
            self.assertEqual([entry["item"] for entry in catalog["active"]], [ITEM_A])
            self.assertEqual(catalog["stale"], [])
            self.assertEqual(len(catalog["incomplete"]), 1)
            self.assertEqual(catalog["incomplete"][0]["item"], ITEM_B)
            self.assertEqual(catalog["incomplete"][0]["reason"], "missing_work")
            self.assertTrue(any(queue == WORK_CATALOG.QUEUE for queue, _ in observed))
            work_queries = [query for queue, query in observed if queue == "work"]
            self.assertTrue(work_queries)
            self.assertTrue(all(query["scope"]["field"] == "body.item"
                                and query["scope"]["value"] in {ITEM_A, ITEM_B}
                                for query in work_queries))
            self.assertEqual({query["scope"]["value"] for query in work_queries},
                             {ITEM_A, ITEM_B})
            self.assertFalse(store.delivered("work", 1, "operator"))
            self.assertFalse(store.delivered(WORK_CATALOG.QUEUE, 1, "operator"))
            self.assertEqual(store._stored_head("work"), work_head)
            self.assertEqual(store._stored_head(WORK_CATALOG.QUEUE), catalog_head)
            self.assertEqual(errors.getvalue(), "")

            observed.clear()
            target_output, target_errors = io.StringIO(), io.StringIO()
            with (patch.dict(os.environ, {"MIZU_CONFIG": str(Path(root) / "config.toml")}),
                  patch("mizu.config.load", return_value=object()),
                  patch("mizu.project.Project", return_value=project),
                  patch.object(VIEW, "query_queue", side_effect=observe_query),
                  patch.object(VIEW, "read_global_messages", side_effect=AssertionError("global scan")),
                  contextlib.redirect_stdout(target_output),
                  contextlib.redirect_stderr(target_errors)):
                self.assertEqual(
                    VIEW.main(["sample", "--catalog", "--item", ITEM_A, "--pages", "1"]),
                    0, target_errors.getvalue())
            targeted = json.loads(target_output.getvalue())
            self.assertEqual(targeted["catalog_scope"], "indexed_item_candidate_evidence_only")
            self.assertFalse(targeted["source_coverage_proved"])
            self.assertEqual(targeted["catalog"]["item_filter"], ITEM_A)
            self.assertEqual([entry["item"] for entry in targeted["catalog"]["active"]], [ITEM_A])
            self.assertEqual(targeted["catalog"]["incomplete"], [])
            targeted_scopes = [query["scope"] for _, query in observed]
            self.assertTrue(targeted_scopes)
            self.assertTrue(all(scope == {"field": "body.item", "value": ITEM_A}
                                for scope in targeted_scopes))
            self.assertFalse(store.delivered("work", 1, "operator"))
            self.assertFalse(store.delivered(WORK_CATALOG.QUEUE, 1, "operator"))
            self.assertEqual(store._stored_head("work"), work_head)
            self.assertEqual(store._stored_head(WORK_CATALOG.QUEUE), catalog_head)

            observed.clear()
            incomplete_output = io.StringIO()
            with (patch.dict(os.environ, {"MIZU_CONFIG": str(Path(root) / "config.toml")}),
                  patch("mizu.config.load", return_value=object()),
                  patch("mizu.project.Project", return_value=project),
                  patch.object(VIEW, "query_queue", side_effect=observe_query),
                  patch.object(VIEW, "read_global_messages", side_effect=AssertionError("global scan")),
                  contextlib.redirect_stdout(incomplete_output),
                  contextlib.redirect_stderr(io.StringIO())):
                self.assertEqual(VIEW.main(["sample", "--catalog", "--item", ITEM_B]), 0)
            incomplete = json.loads(incomplete_output.getvalue())
            self.assertEqual(incomplete["catalog"]["item_filter"], ITEM_B)
            self.assertTrue(incomplete["catalog"]["coverage_incomplete"])
            self.assertFalse(incomplete["source_coverage_proved"])
            self.assertEqual(incomplete["catalog"]["incomplete"][0]["reason"], "missing_work")
            self.assertTrue(all(query["scope"] == {"field": "body.item", "value": ITEM_B}
                                for _, query in observed))

    def test_indexed_item_mode_replays_without_global_queue_scan(self):
        with tempfile.TemporaryDirectory() as root:
            store = QueueStore(Path(root), parse_queues(QUEUES))
            seed_id = "1" * 32
            store.append("work", {"kind": "item", "item": ITEM_A, "rev": 1,
                                   "title": "Indexed", "status": "open"},
                         "role:worker", id=seed_id)
            store.append("work", {"kind": "item", "item": ITEM_B, "rev": 1,
                                   "title": "Unselected", "status": "open"},
                         "role:worker", id="2" * 32)
            project = SimpleNamespace(
                kernel_queues=store, snapshots=SimpleNamespace(binding=lambda _: None))
            queries = []
            actual_query = VIEW.query_queue

            def observe_query(*args, **kwargs):
                queries.append((args[1], kwargs.get("query")))
                return actual_query(*args, **kwargs)

            output, errors = io.StringIO(), io.StringIO()
            with (patch.dict(os.environ, {"MIZU_CONFIG": str(Path(root) / "config.toml")}),
                  patch("mizu.config.load", return_value=object()),
                  patch("mizu.project.Project", return_value=project),
                  patch.object(VIEW, "query_queue", side_effect=observe_query),
                  patch.object(VIEW, "read_global_messages", side_effect=AssertionError("global scan")),
                  contextlib.redirect_stdout(output), contextlib.redirect_stderr(errors)):
                self.assertEqual(VIEW.main(["sample", "--item", ITEM_A]), 0)

        rendered = json.loads(output.getvalue())
        self.assertEqual(rendered["project"], "sample")
        self.assertEqual(rendered["thread"]["item"]["item"], ITEM_A)
        self.assertEqual([entry[0]["id"] for entry in rendered["thread"]["events"]], [seed_id])
        work_queries = [query for queue, query in queries if queue == "work"]
        self.assertTrue(work_queries)
        self.assertTrue(all(query["scope"] == {"field": "body.item", "value": ITEM_A}
                            for query in work_queries))
        self.assertEqual(errors.getvalue(), "")


class QueryPageRules(unittest.TestCase):
    stamp = "2026-01-01T00:00:00+00:00"

    def final_page(self, *rows):
        return {"rows": list(rows), "view_at": self.stamp, "next": None,
                "pending": False, "more": False}

    def seed_row(self):
        seed = row("item", ITEM_A, 1, 1)
        return {"seq": seed["seq"], "id": seed["id"], "author": "role:worker",
                "removed": False,
                "message": {"body": seed["body"], "refs": seed["refs"]}}

    def test_status_choices_follow_declared_work_schema(self):
        self.assertEqual(VIEW.status_choices(), tuple(sorted(SCHEMA["status"]["values"])))
        changed = {"status": {"type": "string", "values": ["ready", "done"]}}
        with patch.object(VIEW, "declaration", return_value=changed):
            args = VIEW.parser().parse_args(["sample", "--status", "ready"])
            self.assertEqual(args.status, "ready")
            with self.assertRaisesRegex(VIEW.ConversionError, "argument error"):
                VIEW.parser().parse_args(["sample", "--status", "open"])
        malformed = {"status": {"type": "string", "values": ["open", "open"]}}
        with patch.object(VIEW, "declaration", return_value=malformed):
            with self.assertRaisesRegex(VIEW.ConversionError, "status declaration is malformed"):
                VIEW.parser()

    def test_main_validates_status_after_argument_mode_preflight(self):
        output, errors = io.StringIO(), io.StringIO()
        with (patch.object(VIEW, "declaration", return_value=SCHEMA),
              patch.object(VIEW, "read_global_messages",
                           side_effect=AssertionError("query before status validation")),
              contextlib.redirect_stdout(output), contextlib.redirect_stderr(errors)):
            self.assertEqual(VIEW.main(["sample", "--status", "ready"]), 1)
        self.assertEqual(output.getvalue(), "")
        self.assertIn("invalid choice: 'ready'", errors.getvalue())

    def test_delivery_flag_requires_item(self):
        output, errors = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(output), contextlib.redirect_stderr(errors):
            self.assertEqual(VIEW.main(["sample", "--deliveries"]), 1)
        self.assertEqual(output.getvalue(), "")
        self.assertIn("--deliveries requires --item", errors.getvalue())

    def test_delivery_diagnostic_requires_complete_disjoint_exact_results(self):
        seed = {**row("item", ITEM_A, 1, 1, author="role:worker"), "removed": False}
        tail = {**row("transition", ITEM_A, 2, 2, author="role:worker",
                      status="doing", holder="role:worker"), "removed": False}
        thread = {"events": [(event, event["body"]) for event in (seed, tail)]}
        one, two = [{"seq": event["seq"], "id": event["id"], "queue": "work",
                     "author": "role:worker", "removed": False, "body.item": ITEM_A}
                    for event in (seed, tail)]
        pending = {**self.final_page(), "pending": True, "more": None, "next": "next-page"}
        final = self.final_page(one)
        cases = (
            ("overlap", [final, self.final_page(two, one)], "conflicting"),
            ("gap", [final, self.final_page()], "incomplete"),
            ("duplicate", [self.final_page(one, one)], "conflicting"),
            ("exact ID", [self.final_page({**one, "id": two["id"]})], "exact live thread event"),
            ("exact seq", [self.final_page({**one, "seq": True})], "exact live thread event"),
            ("removed", [self.final_page({**one, "removed": True})], "exact live thread event"),
            ("missing body", [self.final_page({**one, "body.item": None})], "exact live thread event"),
            ("author", [self.final_page({**one, "author": "operator"})], "exact live thread event"),
            ("row shape", [self.final_page({**one, "unexpected": True})], "malformed.*row"),
            ("too many rows", [self.final_page(*([one] * (VIEW.MAX_ROWS + 1)))], "malformed.*page"),
            ("changed stamp", [pending, {**final, "view_at": event_time(0)}], "view_at"),
            ("final pending", [{**final, "pending": True}], "not exhausted"),
            ("cursor cycle", [pending, pending], "continuation"),
            ("never exhausted", [{**pending, "next": str(i)} for i in range(VIEW.MAX_PAGES)], "exceeds"),
        )
        for label, pages, message in cases:
            with self.subTest(label=label):
                remaining = iter(pages)
                with self.assertRaisesRegex(VIEW.ConversionError, message):
                    VIEW._thread_deliveries(lambda _: next(remaining), ITEM_A, thread,
                                            actor="operator", own_delivery=lambda _: False)

        # Both passes must exhaust even when the expected IDs arrived earlier.
        replies = iter([{**pending, "rows": [one]}, self.final_page(), self.final_page(two)])
        cursors = []

        def query(args):
            cursors.append(args.get("cursor"))
            return next(replies)

        diagnostic = VIEW._thread_deliveries(
            query, ITEM_A, thread, actor="operator",
            own_delivery=lambda seq: seq == one["seq"])
        self.assertEqual(cursors, [None, "next-page", None])
        self.assertEqual(diagnostic["events"], [{"id": one["id"], "delivered": True},
                                                {"id": two["id"], "delivered": False}])

    def test_delivery_diagnostic_chunks_exact_sequences_to_query_limit(self):
        events = [{**row("transition", ITEM_A, seq, seq, author="role:worker"),
                   "removed": False}
                  for seq in range(1, VIEW.MAX_IN_VALUES + 2)]
        thread = {"events": [(event, event["body"]) for event in events]}
        event_by_seq = {event["seq"]: event for event in events}
        delivered = {1, VIEW.MAX_IN_VALUES + 1}
        calls = []

        def query(args):
            where = args["query"]["where"]
            sequence_filter, relation = where["args"]
            values = sequence_filter["values"]
            self.assertLessEqual(len(values), VIEW.MAX_IN_VALUES)
            calls.append((tuple(values), relation["op"]))
            rows = []
            for seq in sorted(values, reverse=True):
                if (seq in delivered) == (relation["op"] == "exists"):
                    event = event_by_seq[seq]
                    rows.append({"seq": seq, "id": event["id"], "queue": "work",
                                 "author": "role:worker", "removed": False,
                                 "body.item": ITEM_A})
            return self.final_page(*rows)

        summary = VIEW._thread_deliveries(
            query, ITEM_A, thread, actor="operator",
            own_delivery=lambda seq: seq in delivered)
        self.assertEqual(len(calls), 4)
        self.assertEqual(summary["events"], [
            {"id": event["id"], "delivered": event["seq"] in delivered}
            for event in events
        ])

    def test_global_deliveries_scans_once_per_partition_across_items(self):
        total = VIEW.MAX_IN_VALUES + 2
        items = [ITEM_A, ITEM_B, ITEM_C]
        by_seq: dict[int, tuple[str, dict]] = {}
        for seq in range(1, total + 1):
            item = items[(seq - 1) % len(items)]
            event = {**row("transition", item, seq, seq, author="role:worker"),
                     "removed": False}
            by_seq[seq] = (item, event)
        selected = {item: [] for item in items}
        for seq in sorted(by_seq):
            item, event = by_seq[seq]
            selected[item].append((event, event["body"]))
        messages = [by_seq[seq][1] for seq in sorted(by_seq)]
        seq_to_item = {seq: item for seq, (item, _) in by_seq.items()}
        seq_to_id = {seq: event["id"] for seq, (_, event) in by_seq.items()}
        own_delivered = {1, VIEW.MAX_IN_VALUES + 1}
        audit_delivered = {2, VIEW.MAX_IN_VALUES + 2}
        calls: list[tuple[str, str]] = []

        def query(args):
            self.assertNotIn("scope", args["query"])
            where = args["query"]["where"]
            # Global scans carry no per-chunk seq predicate.
            self.assertNotIn("values", str(where))
            self.assertNotEqual(where.get("op"), "and")
            self.assertEqual(where.get("relation"), "deliveries")
            principal = where["where"]["value"]
            op = where["op"]
            self.assertIn(principal, ("operator", "role:worker"))
            self.assertIn(op, ("exists", "not_exists"))
            calls.append((op, principal))
            wanted = own_delivered if principal == "operator" else audit_delivered
            rows = []
            for seq in sorted(seq_to_id, reverse=True):
                if (seq in wanted) == (op == "exists"):
                    rows.append({"seq": seq, "id": seq_to_id[seq], "queue": "work",
                                 "author": "role:worker", "removed": False,
                                 "body.item": seq_to_item[seq]})
            return self.final_page(*rows)

        report = VIEW._global_deliveries(
            query, messages, selected, actor="operator",
            own_delivery=lambda seq: seq in own_delivered,
            authorized_targets=("role:worker",),
            audit_deliveries={"role:worker": lambda seq: seq in audit_delivered})
        self.assertEqual(report["actor"], "operator")
        self.assertEqual(report["authorization"], "delivery_audit")
        self.assertEqual(report["coverage"], "replayed_history_events_only")
        self.assertIs(report["source_coverage_proved"], False)
        self.assertEqual(report["replay_event_count"], total)
        self.assertEqual(report["events"], [
            {"item": seq_to_item[seq], "id": seq_to_id[seq],
             "delivered": seq in own_delivered}
            for seq in range(1, total + 1)])
        self.assertEqual(len(report["targets"]), 1)
        self.assertEqual(report["targets"][0]["target"], "role:worker")
        self.assertEqual(report["targets"][0]["events"], [
            {"item": seq_to_item[seq], "id": seq_to_id[seq],
             "delivered": seq in audit_delivered}
            for seq in range(1, total + 1)])
        # Linear: one complete scan per partition and principal, not one full
        # scan per 64-seq chunk. 66 rows need ceil(2*66/64)=3 pages bound but a
        # single exhausted page per scan suffices for the synthetic mock.
        self.assertEqual(len(calls), 2 * 2)
        for principal in ("operator", "role:worker"):
            for op in ("exists", "not_exists"):
                self.assertEqual(calls.count((op, principal)), 1)
        # Selected-thread reuse keeps its exact item scope.
        scoped: list[dict] = []

        def scoped_query(args):
            scoped.append(args["query"])
            where = args["query"]["where"]
            sequence_filter, relation = where["args"]
            values = sequence_filter["values"]
            rows = []
            for seq in sorted(values, reverse=True):
                if (seq in own_delivered) == (relation["op"] == "exists"):
                    item, event = by_seq[seq]
                    if item != ITEM_A:
                        continue
                    rows.append({"seq": seq, "id": event["id"], "queue": "work",
                                 "author": "role:worker", "removed": False,
                                 "body.item": ITEM_A})
            # Thread scope filters to ITEM_A; other items never match.
            rows = [row for row in rows if row["body.item"] == ITEM_A]
            return self.final_page(*rows)

        thread_selected = {ITEM_A: selected[ITEM_A]}
        # Thread path with one item still validates and scopes exactly.
        thread_report = VIEW._thread_deliveries(
            scoped_query, ITEM_A, {"events": thread_selected[ITEM_A]},
            actor="operator", own_delivery=lambda seq: seq in own_delivered)
        self.assertTrue(scoped)
        self.assertTrue(all(entry.get("scope") == {"field": "body.item", "value": ITEM_A}
                            for entry in scoped))
        self.assertEqual(thread_report["events"], [
            {"id": event["id"], "delivered": event["seq"] in own_delivered}
            for event, _ in thread_selected[ITEM_A]])
        # Fail-closed: incomplete partition refuses the whole report.
        def missing_query(args):
            where = args["query"]["where"]
            op = where["op"]
            principal = where["where"]["value"]
            wanted = own_delivered if principal == "operator" else audit_delivered
            rows = []
            for seq in sorted(seq_to_id, reverse=True):
                if seq == 1:
                    continue
                if (seq in wanted) == (op == "exists"):
                    rows.append({"seq": seq, "id": seq_to_id[seq], "queue": "work",
                                 "author": "role:worker", "removed": False,
                                 "body.item": seq_to_item[seq]})
            return self.final_page(*rows)

        with self.assertRaisesRegex(VIEW.ConversionError, "incomplete"):
            VIEW._global_deliveries(
                missing_query, messages, selected, actor="operator",
                own_delivery=lambda seq: seq in own_delivered,
                authorized_targets=("role:worker",),
                audit_deliveries={"role:worker": lambda seq: seq in audit_delivered})
        # Fail-closed: mismatched row refuses the whole report.
        def mismatched_query(args):
            page = query(args)
            if page["rows"]:
                page = dict(page, rows=[dict(page["rows"][0], id="f" * 32), *page["rows"][1:]])
            return page

        with self.assertRaisesRegex(VIEW.ConversionError, "exact live thread event"):
            VIEW._global_deliveries(
                mismatched_query, messages, selected, actor="operator",
                own_delivery=lambda seq: seq in own_delivered,
                authorized_targets=("role:worker",),
                audit_deliveries={"role:worker": lambda seq: seq in audit_delivered})
        # Fail-closed: point cross-check conflict refuses the whole report.
        with self.assertRaisesRegex(VIEW.ConversionError, "conflicting"):
            VIEW._global_deliveries(
                query, messages, selected, actor="operator",
                own_delivery=lambda seq: False,
                authorized_targets=("role:worker",),
                audit_deliveries={"role:worker": lambda seq: seq in audit_delivered})
        # Fail-closed: duplicate seq across items refuses the whole report.
        first_item, first_event = by_seq[1]
        dup_event = dict(first_event)
        dup_selected = {item: list(entries) for item, entries in selected.items()}
        # Same seq in two items with distinct ids still collides on seq.
        other_item = ITEM_B if first_item != ITEM_B else ITEM_C
        other_event = {**row("transition", other_item, 1, 1, author="role:worker"),
                       "removed": False, "id": "e" * 32}
        dup_selected[other_item] = dup_selected[other_item] + [
            (other_event, other_event["body"])]
        with self.assertRaisesRegex(VIEW.ConversionError, "duplicate"):
            VIEW._global_deliveries(
                query, messages, dup_selected, actor="operator",
                own_delivery=lambda seq: seq in own_delivered,
                authorized_targets=("role:worker",),
                audit_deliveries={"role:worker": lambda seq: seq in audit_delivered})
        # Fail-closed: unavailable or mismatched audit configuration refuses.
        with self.assertRaisesRegex(VIEW.ConversionError, "unavailable"):
            VIEW._global_deliveries(
                query, messages, selected, actor="operator",
                own_delivery=lambda seq: seq in own_delivered,
                authorized_targets=("role:worker",),
                audit_deliveries={"role:worker": None})
        with self.assertRaisesRegex(VIEW.ConversionError, "malformed"):
            VIEW._global_deliveries(
                query, messages, selected, actor="operator",
                own_delivery=lambda seq: seq in own_delivered,
                authorized_targets=("role:worker",),
                audit_deliveries={})

    def test_empty_pending_page_continues_and_replay_needs_no_config(self):
        seed = self.seed_row()
        first = {**self.final_page(), "next": "continue", "pending": True, "more": None}
        with patch.object(VIEW, "declaration", side_effect=AssertionError):
            self.assertEqual(VIEW.project_query_pages(
                [(None, first), ("continue", self.final_page(seed))], ITEM_A, SCHEMA),
                [seed["message"]["body"]])
            self.assertEqual(VIEW.project_query_pages([(None, self.final_page())], ITEM_A, SCHEMA), [])

    def test_query_replay_requires_authenticated_author_and_rejects_other_live_writers(self):
        seed = self.seed_row()
        self.assertEqual(VIEW.project_query_pages(
            [(None, self.final_page(seed))], ITEM_A, SCHEMA),
            [seed["message"]["body"]])

        unauthorized = {**seed, "author": "role:reviewer"}
        with self.assertRaisesRegex(VIEW.ConversionError, "author does not match"):
            VIEW.project_query_pages([(None, self.final_page(unauthorized))], ITEM_A, SCHEMA)

        missing = {key: value for key, value in seed.items() if key != "author"}
        with self.assertRaisesRegex(VIEW.ConversionError, "no authenticated author"):
            VIEW.project_query_pages([(None, self.final_page(missing))], ITEM_A, SCHEMA)

    def test_by_id_work_threads_require_the_selected_queue_identity(self):
        seed = row("item", ITEM_A, 1, 1, author="role:worker")
        for queue in ("other", None):
            raw = {"seq": seed["seq"], "id": seed["id"], "author": seed["author"],
                   "removed": False, "message": {"body": seed["body"], "refs": seed["refs"]}}
            if queue is not None:
                raw["queue"] = queue

            def query(args):
                if args["queue"] == "work_lineage":
                    return self.final_page()
                return {"rows": [raw], "view_at": self.stamp, "next": None,
                        "pending": False, "more": False}

            with self.subTest(queue=queue), self.assertRaisesRegex(
                    VIEW.ConversionError, "not a work row"):
                VIEW.project_by_id(query, ITEM_A, SCHEMA)

    def test_by_id_bounds_each_work_thread_to_max_pages(self):
        calls = 0

        def query(args):
            nonlocal calls
            if args["queue"] == "work_lineage":
                return self.final_page()
            calls += 1
            return {"rows": [], "view_at": self.stamp, "next": str(calls),
                    "pending": True, "more": None}

        limit = 2 * VIEW.MAX_REVISIONS + 1
        with self.assertRaisesRegex(VIEW.ConversionError, f"work query exceeds {limit} pages"):
            VIEW.project_by_id(query, ITEM_A, SCHEMA)
        self.assertEqual(calls, limit)

    def test_refuses_malformed_or_incomplete_cursor_chains(self):
        last = self.final_page(self.seed_row())
        first = {**self.final_page(), "next": "continue", "pending": True, "more": None}
        for pages, error in (
            ([], "incomplete"),
            ([(None, first)], "incomplete"),
            ([("continue", last)], "cursor chain"),
            ([(None, first), ("different", last)], "cursor chain"),
            ([(None, last), (None, last)], "cursor chain"),
            ([(None, first), ("continue", first)], "invalid.*continuation"),
            ([(None, first), ("continue", {**last, "view_at": "2026-01-02T00:00:00+00:00"})], "view_at"),
            ([(None, {**first, "next": " "})], "invalid.*continuation"),
            ([(None, {**first, "next": 1})], "invalid.*continuation"),
            ([(None, {**first, "pending": False})], "invalid.*continuation"),
            ([(None, {**last, "pending": True})], "not exhausted"),
            ([(None, {**last, "more": None})], "not exhausted"),
            ([(None, {**last, "view_at": None})], "view_at"),
            ([(None, {**last, "rows": None})], "malformed.*page"),
            ([(None, {key: value for key, value in last.items() if key != "next"})], "malformed.*page"),
        ):
            with self.subTest(pages=pages), self.assertRaisesRegex(VIEW.ConversionError, error):
                VIEW.project_query_pages(pages, ITEM_A, SCHEMA)

    def test_refuses_removed_null_or_malformed_query_rows(self):
        seed = self.seed_row()
        message = seed["message"]
        for raw, error in (
            (None, "not an object"),
            ({**seed, "removed": True}, "removed"),
            ({**seed, "message": None}, "null"),
            ({**seed, "removed": 0}, "removal flag"),
            ({**seed, "message": {"body": message["body"]}}, "malformed.*message"),
            ({**seed, "message": {**message, "refs": ["not an id"]}}, "malformed.*refs"),
            ({**seed, "message": {**message, "body": []}}, "non-object body"),
            ({**seed, "id": None}, "invalid message id"),
            ({**seed, "seq": True}, "invalid sequence"),
        ):
            with self.subTest(row=raw), self.assertRaisesRegex(VIEW.ConversionError, error):
                VIEW.project_query_pages([(None, self.final_page(raw))], ITEM_A, SCHEMA)
        unrelated = {**seed, "message": {**message,
                     "body": {**message["body"], "item": ITEM_B}}}
        self.assertEqual(VIEW.project_query_pages(
            [(None, self.final_page(unrelated))], ITEM_A, SCHEMA), [])
        with self.assertRaisesRegex(VIEW.ConversionError, "duplicate.*sequence"):
            VIEW.project_query_pages(
                [(None, self.final_page(seed, {**seed, "id": "b" * 32}))], ITEM_A, SCHEMA)


if __name__ == "__main__":
    raise SystemExit(unittest.main())
