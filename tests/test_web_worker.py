"""Offline worker IPC regressions: real child/process, cache-seeded fetches.

Decoder tests use a fake OCI CLI and real pipelines; they do not test rootless isolation.
"""
import dataclasses
import http.client
import io
import json
import os
import subprocess
import sys
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from support import Fixture
from mizu.errors import ConfigError, Denied
from mizu.config import MAX_INCLUDE_BYTES, load
from mizu.fs import PREVIEW_BYTES, canonical, digest, now, read_json, write_json
from mizu.process import environment, run
from mizu.protocol import DEFINITIONS
from mizu.web import (FETCH_CACHE_SCHEMA_VERSION, PROBE_RESPONSE_HEADERS_MAX,
                      PROBE_RESPONSE_NAME_MAX, PROBE_RESPONSE_VALUE_MAX, RESPONSE_MEDIA_MAX, Web)
from mizu.web_operations import fetch as page_fetch
from mizu.web_worker import MAX_WEB_WORKER_INPUT_BYTES, _output_limit, bounded
from test_probe import FakeConnection, FakeResponse


MEDIA = "application/pdf"
URL = "https://example.org/document"
RAW = b"%PDF-1.4\nhello from a document\n"
DECODE = [sys.executable, "-c", "import sys; sys.stdout.write('decoded:' + sys.stdin.read())"]
UPPER = [sys.executable, "-c", "import sys; sys.stdout.write(sys.stdin.read().upper())"]



def fake_decoder_https(media=MEDIA, raw=RAW):
    class Connection(FakeConnection):
        def getresponse(self):
            return FakeResponse(200, [("Content-Type", media)], raw)

    return patch.multiple("mizu.web", PinnedHTTPS=Connection, public_addresses=lambda *a: ["fake-address"])


FAKE_OCI = r"""
import json, os, subprocess, sys, time
from pathlib import Path

root = Path(__file__).parent
args = sys.argv[2:]
with (root / 'oci-log').open('a') as f:
    f.write(json.dumps([os.getppid(), args]) + '\n')
if args[:2] == ['image', 'inspect']:
    print('{}')
elif args[0] == 'run':
    if (root / 'reject-network').exists():
        sys.stderr.write('runtime refused network isolation\n' * 300)
        sys.exit(125)
    name = args[args.index('--name') + 1]
    holding = (root / 'hold-container').exists()
    if holding and hasattr(os, 'getpgrp'):
        (root / 'launcher-group').write_text(str(os.getpgrp()))
    (root / name).touch()
    if holding:
        time.sleep(20)
        sys.exit(99)
    entry = next(i for i, x in enumerate(args) if x.startswith('--entrypoint='))
    sys.exit(subprocess.run([args[entry].split('=', 1)[1], *args[entry + 2:]]).returncode)
elif args[:3] == ['rm', '--force', '--ignore']:
    (root / args[-1]).unlink(missing_ok=True)
else:
    sys.exit(125)
"""


class WebWorkerTests(Fixture):
    def fetch_config(self, max_bytes=None):
        settings = {**self.config.web, "hosts": ["example.org"]}
        if max_bytes is not None:
            settings["max_bytes"] = max_bytes
        return dataclasses.replace(self.config, web=settings)

    def seed_cache(self, config, text, **extra):
        url = "https://example.org/receipt"
        raw = text.encode("utf-8")
        receipt = {"id": digest((url + "\n" + digest(raw) + "\n" + str(time.time_ns())).encode()),
                   "url": url, "final_url": url,
                   "retrieved_at": now(), "retrieved_epoch": time.time(),
                   "sha256": digest(raw), "content_type": "text/plain", "text": text,
                   "trust": "external-untrusted",
                   "fetch_policy_digest": digest(canonical({
                       "hosts": sorted(config.web["hosts"]),
                       "intranet": bool(config.web["intranet"]),
                       "max_bytes": config.web["max_bytes"],
                       "receipt_schema": FETCH_CACHE_SCHEMA_VERSION})), **extra}
        write_json(config.data / "web-cache" / f"{digest(url.encode())}.json", receipt)
        return receipt

    def assert_fetch_round_trip(self, character, max_bytes=None):
        import uuid
        config = self.fetch_config(max_bytes)
        text = character * config.web["max_bytes"]
        self.assertEqual(len(text.encode("utf-8")), config.web["max_bytes"])
        receipt = self.seed_cache(config, text)
        run_dir = self.root / uuid.uuid4().hex
        # No parent mocks: bounded starts mizu.web_worker through process.run.
        result = bounded(config, run_dir, "fetch", receipt["url"], lambda: False, "worker")
        self.assertEqual({k: v for k, v in result.items() if k not in ("producer_role", "producer_run")},
                         {**receipt, "id": result["receipt_id"],
                          "receipt_id": result["receipt_id"], "cached": True, "raw_available": False})
        self.assertEqual(result["producer_role"], "worker")
        self.assertEqual(result["producer_run"], run_dir.name)
        web = Web(config.web, config.data / "web-cache", run_dir / "sources")
        self.assertEqual(web.replay(result["receipt_id"], "fetch"), result)

    def test_default_plain_fetch_round_trips(self):
        self.assertEqual(self.config.web["max_bytes"], 524288)
        self.assert_fetch_round_trip("a")

    def test_default_escaped_fetch_round_trips(self):
        self.assertEqual(self.config.web["max_bytes"], 524288)
        self.assert_fetch_round_trip("\x01")

    def test_configured_escaped_fetch_round_trips(self):
        self.assert_fetch_round_trip("\x01", 1024 * 1024)

    def test_probe_escape_heavy_body_reaches_host_policy_in_real_worker(self):
        config = self.fetch_config()
        config = dataclasses.replace(config, web={**config.web,
            "probe_hosts": ["allowed.example"], "probe_methods": ["POST"]})
        for body, exceeds_preview in (("a" * 32768, False), ("\x01" * 32768, True)):
            value = {"url": "https://denied.example/path", "method": "POST",
                     "headers": [], "body": body}
            frame = canonical({"settings": config.web, "cache": str(config.data / "web-cache"),
                               "receipts": str(self.root / "run" / "sources"), "operation": "probe",
                               "value": value, "role": ""})
            self.assertEqual(len(frame) > PREVIEW_BYTES, exceeds_preview)
            with self.subTest(escaped=exceeds_preview):
                with self.assertRaisesRegex(Denied, "Host is not allowlisted"):
                    bounded(config, self.root / "run", "probe", value, lambda: False)

    def test_large_valid_toml_settings_and_escaped_probe_reach_real_worker(self):
        text = self.file.read_text()
        command_line = next(line for line in text.splitlines()
                            if line.lstrip().startswith("search_command ="))
        tab_args = (",\n").join("'" * 3 + "\t" * 108000 + "'" * 3 for _ in range(9))
        large_command = "search_command = [\n" + tab_args + "\n]"
        text = text.replace(command_line, large_command)
        self.file.write_text(text)
        self.assertLessEqual(self.file.stat().st_size, MAX_INCLUDE_BYTES)
        config = load(self.file)
        config = dataclasses.replace(config, web={**config.web,
            "probe_hosts": ["allowed.example"], "probe_methods": ["POST"]})
        value = {"url": "https://denied.example/path", "method": "POST",
                 "headers": [], "body": "\x01" * 32768}
        frame = canonical({"settings": config.web, "cache": str(config.data / "web-cache"),
                           "receipts": str(self.root / "run" / "sources"), "operation": "probe",
                           "value": value, "role": ""})
        self.assertGreater(len(frame), 2 * MAX_INCLUDE_BYTES)
        self.assertLessEqual(len(frame), MAX_WEB_WORKER_INPUT_BYTES)
        with self.assertRaisesRegex(Denied, "Host is not allowlisted"):
            bounded(config, self.root / "run", "probe", value, lambda: False)

    def test_parent_rejects_oversized_worker_settings_before_spawn(self):
        config = self.fetch_config()
        config = dataclasses.replace(config, web={**config.web,
            "search_command": ["x" * MAX_WEB_WORKER_INPUT_BYTES]})
        with patch("mizu.web_worker.run") as spawn:
            with self.assertRaisesRegex(Denied, "Web worker request exceeds input byte limit"):
                bounded(config, self.root / "run", "search", {"query": "x"}, lambda: False)
        spawn.assert_not_called()

    def test_poisoned_cache_exceeding_ipc_limit_is_denied(self):
        import uuid as _uuid
        config = self.fetch_config()
        maximum = _output_limit("fetch", config.web["max_bytes"])
        # Arbitrary cache fields are not shaped like generated receipts.
        receipt = self.seed_cache(config, "cached text",
                                  poison={"oversized": "\x01" * (maximum // 6 + 1)})
        self.assertGreater(len(canonical({**receipt, "cached": True})), maximum)
        with self.assertRaisesRegex(Denied, r"Web operation failed \(output_limit\)"):
            bounded(config, self.root / _uuid.uuid4().hex, "fetch", receipt["url"], lambda: False, "worker")


class WebWorkerLimitTests(unittest.TestCase):
    def test_worker_input_limit_covers_schema_maximum_escaped_probe(self):
        properties = DEFINITIONS["probe"][1]["properties"]
        headers = properties["headers"]
        header_properties = headers["items"]["properties"]
        escaped_chars = (properties["body"]["maxLength"] + properties["url"]["maxLength"]
                         + properties["method"]["maxLength"]
                         + headers["maxItems"] * (header_properties["name"]["maxLength"]
                                                    + header_properties["value"]["maxLength"]))
        required = 2 * MAX_INCLUDE_BYTES + 6 * escaped_chars + 2 * 64 * 1024
        self.assertEqual(MAX_WEB_WORKER_INPUT_BYTES, 3 * MAX_INCLUDE_BYTES)
        self.assertLessEqual(required, MAX_WEB_WORKER_INPUT_BYTES)

    def test_worker_rejects_oversized_stdin_before_json_parse(self):
        root = Path(__file__).resolve().parents[1] / "src"
        result = subprocess.run([sys.executable, "-m", "mizu.web_worker"],
                                input=b" " * (MAX_WEB_WORKER_INPUT_BYTES + 1),
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                env=environment(extra={"PYTHONPATH": str(root)}),
                                timeout=10, check=False)
        stderr = result.stderr.decode("utf-8", "replace")
        self.assertEqual(result.returncode, 1)
        self.assertIn("Web worker input exceeds byte limit", stderr)
        self.assertNotIn("JSON", stderr)

    def test_single_response_arithmetic_and_search_floor(self):
        header_allowance = 6 * PROBE_RESPONSE_HEADERS_MAX * (
            PROBE_RESPONSE_NAME_MAX + PROBE_RESPONSE_VALUE_MAX)
        self.assertEqual(header_allowance, 3244032)
        for max_bytes in (1, 524288, 1024 * 1024, 16777216):
            with self.subTest(max_bytes=max_bytes):
                self.assertEqual(_output_limit("fetch", max_bytes),
                                 max(2 * 1024 * 1024, 6 * max_bytes + 64 * 1024))
                self.assertEqual(_output_limit("probe", max_bytes),
                                 max(2 * 1024 * 1024, 6 * max_bytes + 64 * 1024 + header_allowance))
                self.assertEqual(_output_limit("search", max_bytes), 2 * 1024 * 1024)
                self.assertIs(type(_output_limit("probe", max_bytes)), int)
        self.assertEqual(_output_limit("probe", 524288) - _output_limit("fetch", 524288),
                         header_allowance)
        # Configured upper bound: arithmetic only, no 16 MiB body allocation.
        self.assertEqual(_output_limit("fetch", 16777216), 100728832)
        self.assertEqual(_output_limit("probe", 16777216), 103972864)


class FetchMediaTests(Fixture):
    def test_fetch_requires_complete_bounded_http_body(self):
        cases = (
            ("short", b"Content-Length: 10\r\n", b"abc", "incomplete"),
            ("fixed", b"Content-Length: 3\r\n", b"abc", None),
            # The parser ignores Content-Length when chunked framing is present.
            ("chunked", b"Transfer-Encoding: chunked\r\nContent-Length: 10\r\n",
             b"3\r\nabc\r\n0\r\n\r\n", None),
            ("close", b"", b"abc", None),
            ("missing-last-chunk", b"Transfer-Encoding: chunked\r\n", b"3\r\nabc\r\n", "incomplete"),
            ("short-chunk", b"Transfer-Encoding: chunked\r\n", b"5\r\nabc", "incomplete"),
            ("oversize", b"Content-Length: 4\r\n", b"abcd", "exceeds byte limit"),
        )
        for name, headers, body, error in cases:
            with self.subTest(name=name):
                wire = b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\n" + headers + b"\r\n" + body
                response = http.client.HTTPResponse(Mock(makefile=lambda *args: io.BytesIO(wire)))
                response.begin()
                import uuid as _uuid
                _run = _uuid.uuid4().hex
                web = Web({**self.config.web, "hosts": ["example.org"], "max_bytes": 3},
                          self.root / name / "cache", self.root / name / _run / "sources",
                          "worker", run=_run)
                with response, patch("mizu.web.public_addresses", return_value=[]), \
                     patch("mizu.web.PinnedHTTPS") as connection:
                    connection.return_value.getresponse.return_value = response
                    if error:
                        with self.assertRaisesRegex(Denied, error):
                            web.fetch("https://example.org/body")
                    else:
                        record = web.fetch("https://example.org/body")
                        self.assertEqual(record["text"], "abc")
                        self.assertEqual(web.replay(record["receipt_id"], "fetch"), record)
                self.assertEqual(len(list(web.cache.glob("*.json"))), 0 if error else 1)
                self.assertEqual(len(list(web.receipts.glob("*/receipt.json"))), 0 if error else 1)
                connection.return_value.close.assert_called_once()

    def test_fetch_raw_response_limit_is_unchanged(self):
        import uuid as _uuid
        config = dataclasses.replace(self.config, web={**self.config.web,
                                    "hosts": ["example.org"], "max_bytes": 3})
        _run = _uuid.uuid4().hex
        web = Web(config.web, config.data / "web-cache", self.root / _run / "sources",
                  "worker", run=_run)
        response = Mock(status=200)
        response.getheader.side_effect = lambda name, default=None: {
            "Content-Type": "text/plain"}.get(name, default)
        response.read.return_value = b"four"
        with patch("mizu.web.public_addresses", return_value=[]), \
             patch("mizu.web.PinnedHTTPS") as connection:
            connection.return_value.getresponse.return_value = response
            with self.assertRaisesRegex(Denied, "Web response exceeds byte limit"):
                web.fetch("https://example.org/over-limit")
        response.read.assert_called_once_with(4)
        connection.assert_called_once()
        self.assertFalse((web.cache / f"{digest(b'https://example.org/over-limit')}.json").exists())

    def test_long_content_type_is_bounded_without_changing_media_decision(self):
        import uuid as _uuid
        config = dataclasses.replace(self.config, web={**self.config.web, "hosts": ["example.org"]})
        _run = _uuid.uuid4().hex
        web = Web(config.web, config.data / "web-cache", self.root / _run / "sources",
                  "worker", run=_run)
        # Not exactly text/html: preserve the original decision not to parse HTML.
        media = "text/html" + "é" * 512
        raw = b"<p>keep markup</p>"
        response = Mock(status=200, length=0)
        response.getheader.side_effect = lambda name, default=None: {
            "Content-Type": media + "; charset=utf-8"}.get(name, default)
        response.read.return_value = raw
        with patch("mizu.web.public_addresses", return_value=[]), \
             patch("mizu.web.PinnedHTTPS") as connection:
            connection.return_value.getresponse.return_value = response
            record = web.fetch("https://example.org/media")
        self.assertEqual(RESPONSE_MEDIA_MAX, 256)
        self.assertEqual(len(record["content_type"]), RESPONSE_MEDIA_MAX)
        self.assertEqual(record["content_type"], media[:RESPONSE_MEDIA_MAX])
        self.assertEqual(record["text"], raw.decode("utf-8"))
        response.read.assert_called_once_with(config.web["max_bytes"] + 1)
        self.assertEqual(web.replay(record["receipt_id"], "fetch"), record)
        cached = read_json(web.cache / f"{digest(record['url'].encode())}.json")
        self.assertEqual({k: v for k, v in cached.items() if k != "id"},
                         {k: v for k, v in record.items() if k not in ("id", "receipt_id", "raw_available",
                                                                        "producer_role", "producer_run")})


if __name__ == "__main__":
    unittest.main()


class FetchDecoderTests(Fixture):
    """Configured decoders decode once on fetch and identically on replay."""

    def setUp(self):
        super().setUp()
        runtime = self.root / "fake-oci.py"
        runtime.write_text(FAKE_OCI)
        self.config = dataclasses.replace(self.config, sandbox=dataclasses.replace(
            self.config.sandbox, executable="podman", namespace_helper=(sys.executable, str(runtime)),
            image="sha256:" + "a" * 64, network="host", env={"OPERATOR_ENV": "value"},
            mounts=({"source": str(self.root), "target": "/extra"},)))
        self.context_for_web = self.context()
        self.settings = {**self.config.web, "hosts": ["example.org"], "cache_seconds": 1800}
        self.web = self.context_for_web.web
        self.web.settings = self.settings

    def fetch(self, media=MEDIA, raw=RAW, url=URL):
        with fake_decoder_https(media, raw):
            return self.web.fetch(url)

    def worker(self, operation, value, cancel=lambda: False, raw=RAW):
        config = dataclasses.replace(self.config, web=self.web.settings)
        context = self.context_for_web
        # Keep the real subprocess and IPC; replace only its HTTPS transport.
        code = (f"import sys; sys.path.insert(0, {str(Path(__file__).resolve().parent)!r})\n"
                "from test_web_worker import fake_decoder_https\n"
                "from mizu.web_worker import main\n"
                f"with fake_decoder_https(raw={raw!r}): raise SystemExit(main())\n")
        with patch("mizu.web_worker.run", side_effect=lambda argv, **kw: run([argv[0], "-c", code], **kw)):
            return context._bounded_web_operation(config, context.run_dir, operation, value, cancel, context.role.name)

    def oci_calls(self):
        return [json.loads(line) for line in (self.root / "oci-log").read_text().splitlines()]

    def declare(self, command):
        self.web.settings = {**self.settings, "decoders": {MEDIA: command}}

    def test_declared_decoder_decodes_fetch_cache_and_replay(self):
        self.declare(DECODE)
        first = self.fetch()
        expected = "decoded:" + RAW.decode()
        self.assertEqual(first["text"], expected)
        self.assertEqual(first["content_type"], MEDIA)
        self.assertEqual(first["decoder"], DECODE)
        cached = self.fetch()
        self.assertTrue(cached["cached"])
        self.assertEqual(cached["text"], expected)
        self.assertEqual(cached["decoder"], DECODE)
        self.assertEqual(self.web.replay(first["receipt_id"], "fetch"), first)

    def test_worker_decoder_receives_exact_bytes_with_network_none(self):
        raw = b"\x00\xff\r\n%PDF\x81"
        self.declare([sys.executable, "-c", "import sys; print(sys.stdin.buffer.read().hex())"])
        result = self.worker("fetch", URL, raw=raw)
        self.assertEqual(result["text"], raw.hex() + "\n")
        self.assertEqual(self.web.raw_source(result["receipt_id"])[1]["sha256"], digest(raw))
        (_, inspect), (owner, launch), (cleanup_owner, removal) = self.oci_calls()
        self.assertEqual(inspect, ["image", "inspect", self.config.sandbox.image])
        self.assertEqual([flag for flag in launch if flag.startswith("--network")], ["--network=none"])
        self.assertIn("--interactive", launch)
        self.assertNotIn("--volume", launch)
        self.assertNotIn("--mount", launch)
        self.assertNotIn("OPERATOR_ENV=value", launch)
        self.assertEqual(cleanup_owner, owner)
        self.assertEqual(removal, ["rm", "--force", "--ignore", launch[launch.index("--name") + 1]])
        self.assertFalse(list(self.root.glob("mizu-web-*")))
        self.assertFalse(list((self.context_for_web.run_dir / "commands").glob("mizu-web-*")))

    def test_worker_reports_unavailable_boundary_without_host_fallback(self):
        log = self.root / "decoder-calls"
        self.declare(self.labelled_decoder(log))
        for missing_image in (True, False):
            with self.subTest(missing_image=missing_image):
                original = self.config
                if missing_image:
                    self.config = dataclasses.replace(original, sandbox=dataclasses.replace(original.sandbox, image=""))
                else:
                    (self.root / "reject-network").touch()
                try:
                    with self.assertRaisesRegex(Denied, "Decoder isolation unavailable for application/pdf"):
                        self.worker("fetch", URL)
                finally:
                    self.config = original
                self.assertFalse(log.exists())
                self.assertFalse(self.web.cache.exists())
        self.assertEqual([args[0] for _, args in self.oci_calls()], ["image", "run", "rm"])

    def test_context_removes_only_the_decoder_container_after_worker_cancellation(self):
        self.declare(DECODE)
        (self.root / "hold-container").touch()
        unrelated = self.root / "other-container"
        unrelated.touch()
        with self.assertRaisesRegex(Denied, r"Web operation failed \(cancelled\)"):
            self.worker("fetch", URL, cancel=lambda: bool(list(self.root.glob("mizu-web-*"))))
        (_, _), (worker_pid, launch), (cleanup_owner, removal) = self.oci_calls()
        self.assertNotEqual(worker_pid, os.getpid())
        if hasattr(os, "getpgrp"):
            self.assertEqual(int((self.root / "launcher-group").read_text()), worker_pid)
        self.assertEqual(cleanup_owner, os.getpid())
        self.assertEqual(removal, ["rm", "--force", "--ignore", launch[launch.index("--name") + 1]])
        self.assertTrue(unrelated.exists())
        self.assertFalse(list(self.root.glob("mizu-web-*")))
        self.assertFalse(list((self.context_for_web.run_dir / "commands").glob("mizu-web-*")))

    def test_feed_search_and_updates_use_the_decoder_boundary(self):
        self.declare([sys.executable, "-c", "import sys; sys.stdout.buffer.write(sys.stdin.buffer.read()[1:])"])
        self.web.settings = {**self.web.settings, "feeds": [URL], "cache_seconds": 0}
        raw = (b'\xff<rss><channel><item><guid>one</guid><title>one</title>'
               b'<link>https://example.org/one</link></item></channel></rss>')
        search = self.worker("search", "one", raw=raw)
        self.assertEqual(search["trust"], "external-untrusted")
        self.assertEqual(search["results"][0]["title"], "one")
        self.assertEqual(self.worker("feed_updates", URL, raw=raw)["entries"][0]["title"], "one")
        launches = [args for _, args in self.oci_calls() if args[0] == "run"]
        self.assertEqual(len(launches), 2)
        self.assertTrue(all("--network=none" in launch for launch in launches))

    def test_undeclared_media_is_refused_and_named(self):
        self.assertEqual(self.config.web["decoders"], {})
        with self.assertRaises(Denied) as refused:
            self.fetch()
        self.assertIn(MEDIA, str(refused.exception))
        self.assertIn("no decoder is declared", str(refused.exception))

    def test_changing_declaration_is_a_cache_miss(self):
        self.declare(DECODE)
        first = self.fetch()
        self.assertTrue(self.fetch()["cached"])
        self.declare(UPPER)
        changed = self.fetch()
        self.assertNotIn("cached", changed)
        self.assertEqual(changed["text"], RAW.decode().upper())
        self.assertEqual(changed["decoder"], UPPER)
        self.assertNotEqual(changed["receipt_id"], first["receipt_id"])
        self.assertEqual(self.web.replay(changed["receipt_id"], "fetch"), changed)

    def test_failing_decoder_fails_closed_with_bounded_diagnostic(self):
        self.declare([sys.executable, "-c",
                      "import sys; sys.stderr.write('E' * 5000); sys.exit(3)"])
        with self.assertRaises(Denied) as refused:
            self.fetch()
        message = str(refused.exception)
        self.assertIn(MEDIA, message)
        self.assertIn("external-untrusted", message)
        self.assertIn("tail capped at 2048 bytes", message)
        self.assertLess(len(message), 2400)

    def test_decoder_output_limit_fails_closed(self):
        self.web.settings = {**self.settings, "max_bytes": 16,
                             "decoders": {MEDIA: [sys.executable, "-c",
                                                  "import sys; sys.stdout.write('x' * 1000)"]}}
        with self.assertRaisesRegex(Denied, "Decoder for application/pdf failed"):
            self.fetch(raw=b"%PDF")

    def test_decoder_configuration_shape(self):
        original = self.file.read_text()

        def write(declaration):
            self.file.write_text(original.replace(
                "[materialize]", f"decoders = {declaration}\n\n[materialize]", 1))

        write('{"application/pdf" = ["python3", "-c", "print(1)"]}')
        self.assertEqual(load(self.file).web["decoders"],
                         {"application/pdf": ["python3", "-c", "print(1)"]})
        for bad in ('"python3"', '{"application/pdf" = []}',
                    '{"application/pdf" = "python3"}',
                    '{"application/pdf" = ["python3", ""]}',
                    r'{"application/pdf" = ["python3", "a\nb"]}',
                    r'{"application/pdf" = ["python3", "\u0000"]}',
                    '{"" = ["python3"]}', '{"application/pdf" = [3]}'):
            with self.subTest(bad=bad):
                write(bad)
                with self.assertRaisesRegex(ConfigError, "web.decoders"):
                    load(self.file)

    def labelled_decoder(self, log):
        """A real child decoder that logs and labels every invocation."""
        script = ("import sys\n"
                  f"handle = open({str(log)!r}, 'a')\n"
                  "handle.write('call\\n')\n"
                  "handle.close()\n"
                  "sys.stdout.write('labeled:' + sys.stdin.read())\n")
        return [sys.executable, "-c", script]

    def test_paged_replay_reuses_one_decoded_text(self):
        log = self.root / "decoder-calls"
        self.declare(self.labelled_decoder(log))
        first = self.fetch()
        expected = "labeled:" + RAW.decode()
        self.assertEqual(first["text"], expected)
        self.assertEqual(log.read_text(), "call\n")
        identity = first["receipt_id"]
        record = read_json(self.web.receipts / identity / "receipt.json")
        self.assertNotIn("text", record["result"])
        artifact = self.web.receipts / identity / "decoded"
        self.assertEqual(artifact.read_bytes(), expected.encode("utf-8"))
        self.assertEqual(record["decoded"], {
            "representation": "decoded-fetch-text",
            "byte_length": len(expected.encode("utf-8")),
            "sha256": digest(expected.encode("utf-8"))})
        self.assertEqual(self.web.raw_source(identity)[1]["sha256"], digest(RAW))
        context = SimpleNamespace(web=self.web)
        collected = ""
        for offset in range(0, len(expected), 7):
            page = page_fetch(context, {"receipt_id": identity, "offset": offset, "limit": 7})
            self.assertEqual(page["receipt_id"], identity)
            self.assertEqual(page["text"], expected[offset:offset + 7])
            collected += page["text"]
        self.assertEqual(collected, expected)
        self.assertEqual(self.web.replay(identity, "fetch")["text"], expected)
        self.assertEqual(log.read_text(), "call\n")

    def test_replay_ignores_a_changed_decoder_declaration(self):
        log = self.root / "decoder-calls"
        self.declare(self.labelled_decoder(log))
        first = self.fetch()
        expected = first["text"]
        self.assertEqual(log.read_text(), "call\n")
        self.declare(UPPER)
        with patch("mizu.web.decode_fetch", side_effect=AssertionError("decoder rerun on replay")):
            self.assertEqual(self.web.replay(first["receipt_id"], "fetch")["text"], expected)
        without_declaration = Web(self.settings, self.web.cache, self.web.receipts)
        with patch("mizu.web.decode_fetch", side_effect=AssertionError("decoder rerun on replay")):
            self.assertEqual(without_declaration.replay(first["receipt_id"], "fetch")["text"], expected)
        self.assertEqual(log.read_text(), "call\n")

    def test_replay_without_decoder_ignores_later_decoder_declaration(self):
        raw = b"hello plain text"
        media = "text/plain"
        first = self.fetch(media=media, raw=raw)
        self.assertNotIn("decoder", first)
        expected = raw.decode("utf-8")
        self.assertEqual(first["text"], expected)
        self.assertEqual(self.web.replay(first["receipt_id"], "fetch")["text"], expected)
        self.web.settings = {**self.settings, "decoders": {media: UPPER}}
        self.web.decoder = Mock(side_effect=AssertionError("decoder must not run on replay"))
        self.assertEqual(self.web.replay(first["receipt_id"], "fetch")["text"], expected)
        self.web.decoder.assert_not_called()

    def test_tampered_decoded_text_is_denied_without_decoder_fallback(self):
        log = self.root / "decoder-calls"
        self.declare(self.labelled_decoder(log))
        first = self.fetch()
        artifact = self.web.receipts / first["receipt_id"] / "decoded"
        artifact.unlink()
        artifact.write_bytes(b"tampered text")
        with patch("mizu.web.decode_fetch", side_effect=AssertionError("decoder rerun on replay")):
            with self.assertRaisesRegex(Denied, "decoded text length or SHA-256 mismatch"):
                self.web.replay(first["receipt_id"], "fetch")
        self.assertEqual(log.read_text(), "call\n")

    def test_legacy_decoder_receipt_without_decoded_text_is_denied(self):
        log = self.root / "decoder-calls"
        self.declare(self.labelled_decoder(log))
        first = self.fetch()
        source = self.web.receipts / first["receipt_id"]
        record = read_json(source / "receipt.json")
        record.pop("decoded")
        legacy_id = digest(canonical(record))
        (source / "decoded").unlink()
        legacy = source.rename(self.web.receipts / legacy_id)
        write_json(legacy / "receipt.json", record)
        self.declare(UPPER)  # Current settings differ; replay must deny, not re-decode.
        with patch("mizu.web.decode_fetch", side_effect=AssertionError("decoder rerun on replay")):
            with self.assertRaisesRegex(Denied, "Retained decoded text missing"):
                self.context_for_web._op_fetch({"receipt_id": legacy_id})
        launches = [args for _, args in self.oci_calls() if args[0] == "run"]
        self.assertEqual(len(launches), 1)
        self.assertEqual(log.read_text(), "call\n")

    def invalid_decoder(self):
        """A real decoder whose stdout is exactly 32 invalid UTF-8 bytes."""
        return [sys.executable, "-c", "import sys; sys.stdout.buffer.write(b'\\xff' * 32)"]

    def test_invalid_utf8_decoded_text_boundary_and_body_only_mount(self):
        expected = "\ufffd" * 32
        encoded = expected.encode("utf-8")
        self.web.settings = {**self.settings, "max_bytes": 64,
                             "decoders": {MEDIA: self.invalid_decoder()}}
        first = self.fetch()
        self.assertEqual(first["text"], expected)
        self.assertTrue(first["raw_available"])
        identity = first["receipt_id"]
        record = read_json(self.web.receipts / identity / "receipt.json")
        artifact = self.web.receipts / identity / "decoded"
        self.assertEqual(len(encoded), 96)
        self.assertEqual(artifact.read_bytes(), encoded)
        self.assertEqual(record["decoded"], {
            "representation": "decoded-fetch-text",
            "byte_length": len(encoded), "sha256": digest(encoded)})
        with patch("mizu.web.decode_fetch", side_effect=AssertionError("decoder rerun on replay")):
            self.assertEqual(self.web.replay(identity, "fetch")["text"], expected)
        mount, metadata = self.web.raw_source(identity)
        self.assertEqual({path.name for path in mount.iterdir()}, {"body"})
        self.assertEqual(metadata["sha256"], digest(RAW))

        # A second live fetch (cache removed) keeps the same decoded text.
        (self.web.cache / f"{digest(URL.encode())}.json").unlink()
        live = self.fetch()
        self.assertNotIn("cached", live)
        self.assertTrue(live["raw_available"])
        self.assertEqual(live["text"], expected)
        self.assertEqual((self.web.receipts / live["receipt_id"] / "decoded").read_bytes(), encoded)

        # A cache-seeded retry stays text-only but returns identical text.
        write_json(self.web.cache / f"{digest(URL.encode())}.json", {**first, "cached": True})
        cached = self.fetch()
        self.assertTrue(cached["cached"])
        self.assertFalse(cached["raw_available"])
        self.assertEqual(cached["text"], expected)

    def test_retain_failure_does_not_commit_cache_entry(self):
        self.web.settings = {**self.settings, "max_bytes": 64,
                             "decoders": {MEDIA: self.invalid_decoder()}}
        cache_file = self.web.cache / f"{digest(URL.encode())}.json"
        original = Web.retain
        calls = 0

        def fail_once(web, kind, result, raw=None):
            nonlocal calls
            calls += 1
            if calls == 1:
                raise Denied("forced retention failure")
            return original(web, kind, result, raw)

        with patch.object(Web, "retain", fail_once):
            with self.assertRaisesRegex(Denied, "forced retention failure"):
                self.fetch()
        self.assertEqual(calls, 1)
        self.assertFalse(cache_file.exists())
        recovered = self.fetch()
        self.assertNotIn("cached", recovered)
        self.assertTrue(recovered["raw_available"])
        self.assertEqual(recovered["text"], "\ufffd" * 32)
        self.assertTrue(cache_file.exists())

    def test_decoder_receipt_exposes_only_the_raw_body_to_experiments(self):
        self.declare(DECODE)
        first = self.fetch()
        mount, metadata = self.web.raw_source(first["receipt_id"])
        self.assertEqual({path.name for path in mount.iterdir()}, {"body"})
        self.assertEqual((mount / "body").read_bytes(), RAW)
        self.assertEqual(metadata["sha256"], digest(RAW))
