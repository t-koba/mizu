"""Aggregate event retention is policy; transport parsing stays fixed mechanism. Offline only."""
import dataclasses
import json
import os
import queue
import sys
import threading
import unittest
from unittest.mock import patch

from support import Fixture
from mizu import platform
from mizu.drivers import DIAGNOSTICS_TAIL_BYTES, EVENT_RECORD_BYTES, EVENT_STREAM_BYTES
from mizu.engine_channel import Channel, stream_budget
from mizu.errors import ProtocolError
from mizu.fs import read_json


# 512 records with 200-byte payloads exceed the 64 KiB retention budget and
# span more than one 64 KiB pipe read, while still checking parsing after
# truncation without spending time on 20,000 synthetic records.
FLOOD_LINES = 512


def _flood_argv():
    # Byte-exact on every host: binary writes never translate LF to CRLF the
    # way Windows text-mode stdout does, so retained+dropped accounting holds.
    return [sys.executable, "-c",
            "import json,sys\n"
            f"for i in range({FLOOD_LINES}):\n"
            " sys.stdout.buffer.write((json.dumps({'type':'tick','n':i,'pad':'x'*200})+'\\n').encode())"]


class EventEvidenceTests(Fixture):
    @staticmethod
    def _frame(size):
        prefix, suffix = b'{"type":"tick","pad":"', b'"}\n'
        padding = size - len(prefix) - len(suffix)
        if padding < 0:
            raise ValueError("frame size too small")
        return prefix + b'x' * padding + suffix

    @staticmethod
    def _chunks(data):
        return [data[i:i + 65536] for i in range(0, len(data), 65536)]

    def _read_blocks(self, *blocks):
        channel = Channel.__new__(Channel)
        channel.stop = threading.Event()
        channel.records = queue.Queue()
        channel.stream_budget = EVENT_STREAM_BYTES
        channel.raw = bytearray()
        channel.retained_bytes = channel.dropped_bytes = 0
        channel.truncated = False
        with patch("mizu.engine_channel.platform.wait_pipe", return_value=True), patch("mizu.engine_channel.platform.read_pipe", side_effect=[*blocks, b""]):
            channel._read(object(), True, .1)
        items = []
        while not channel.records.empty():
            items.append(channel.records.get_nowait())
        return channel, items

    def test_stderr_retains_bounded_tail_across_chunks(self):
        channel = Channel.__new__(Channel)
        channel.stop = threading.Event()
        channel.diagnostics = bytearray()
        marker = b"FINAL FAILURE: provider exited\n"
        payload = b"o" * DIAGNOSTICS_TAIL_BYTES + b"new log\n" + marker
        blocks = self._chunks(payload)
        with patch("mizu.engine_channel.platform.wait_pipe", return_value=True), patch("mizu.engine_channel.platform.read_pipe", side_effect=[*blocks, b""]):
            channel._read(object(), False, .1)

        retained = bytes(channel.diagnostics)
        self.assertEqual(len(retained), DIAGNOSTICS_TAIL_BYTES)
        self.assertEqual(retained, payload[-DIAGNOSTICS_TAIL_BYTES:])
        self.assertTrue(retained.endswith(marker))

    def _channel(self, argv, label, budget=None):
        ctx = self.context()
        if budget is not None:
            ctx.config = dataclasses.replace(
                ctx.config, limits=dataclasses.replace(ctx.config.limits, event_stream_bytes=budget))
        return Channel(ctx, argv, dict(os.environ), str(ctx.run_dir), label)

    def test_partial_reader_start_reaps_and_tracks_the_driver(self):
        ctx = self.context()
        start = threading.Thread.start
        attempts = iter((True, False))

        def fail_second(thread):
            if not next(attempts):
                raise RuntimeError('reader unavailable')
            start(thread)

        argv = [sys.executable, '-c', 'import sys; sys.stdin.read()']
        with patch.object(threading.Thread, 'start', fail_second), \
                self.assertRaisesRegex(RuntimeError, 'reader unavailable'):
            Channel(ctx, argv, dict(os.environ), str(ctx.run_dir), 'partial')
        channel, = ctx._driver_channels
        self.assertTrue(channel.quiescent)
        process = channel.process
        self.assertTrue(all(stream.closed for stream in (process.stdin, process.stdout, process.stderr)))

    def _drain(self, channel, *, swallow=True):
        received = 0
        try:
            while True:
                channel.receive()
                received += 1
        except ProtocolError:
            if not swallow:
                raise
        return received

    def test_policy_default_matches_mechanism_default(self):
        from mizu.config import Limits
        self.assertEqual(Limits().event_stream_bytes, EVENT_STREAM_BYTES)
        self.assertEqual(stream_budget(object()), EVENT_STREAM_BYTES)

    def test_overflow_keeps_parsing_and_marks_truncation(self):
        budget = 65536
        channel = self._channel(_flood_argv(), "flood", budget)
        try:
            received = self._drain(channel)
        finally:
            channel.close()
        self.assertEqual(received, FLOOD_LINES)
        self.assertTrue(channel.truncated)
        events = channel.context.run_dir / "flood-events.jsonl"
        self.assertEqual(events.stat().st_size, budget)
        total = sum(len(json.dumps({"type": "tick", "n": i, "pad": "x" * 200}).encode()) + 1
                    for i in range(FLOOD_LINES))
        self.assertEqual(channel.retained_bytes, budget)
        self.assertEqual(channel.retained_bytes + channel.dropped_bytes, total)
        marker = read_json(channel.context.run_dir / "flood-events-truncated.json")
        self.assertTrue(marker["truncated"])
        self.assertEqual(marker["stream_budget"], budget)
        self.assertEqual(marker["retained_bytes"], budget)
        self.assertEqual(marker["dropped_bytes"], total - budget)

    def test_readers_capture_configured_pipe_policy(self):
        config = dataclasses.replace(self.config, limits=dataclasses.replace(
            self.config.limits, pipe_poll_interval_ms=500))
        wait, seen = platform.wait_pipe, []
        def observe(stream, stop, timeout=None):
            seen.append((timeout, platform.current_pipe_poll_interval()))
            return wait(stream, stop, timeout)
        with config.runtime_policy(), patch('mizu.engine_channel.platform.wait_pipe', side_effect=observe):
            channel = self._channel([sys.executable, '-c', 'import json; print(json.dumps({"type":"done"}))'], 'policy')
            try:
                self.assertEqual(self._drain(channel), 1)
            finally:
                channel.close()
        self.assertTrue(seen)
        self.assertEqual(set(seen), {(.5, .1)})
        self.assertTrue(all(not reader.is_alive() for reader in channel.readers))

    def test_no_marker_without_overflow(self):
        channel = self._channel(
            [sys.executable, "-c", "print('{\"type\":\"done\"}')"], "small")
        try:
            self._drain(channel)
        finally:
            channel.close()
        self.assertFalse(channel.truncated)
        self.assertFalse((channel.context.run_dir / "small-events-truncated.json").exists())

    def test_single_record_past_transport_bound_fails_closed(self):
        channel = self._channel(
            [sys.executable, "-c",
             "import sys; sys.stdout.write('x' * (2 * 1024 * 1024))"], "huge")
        try:
            with self.assertRaises(ProtocolError):
                self._drain(channel, swallow=False)
        finally:
            channel.close()
        self.assertGreater(len(channel.raw), EVENT_RECORD_BYTES)

    def test_newline_terminated_record_obeys_exact_byte_boundary(self):
        _, items = self._read_blocks(*self._chunks(self._frame(EVENT_RECORD_BYTES)))
        self.assertEqual(len(items[0]["pad"]),
                         EVENT_RECORD_BYTES - len(b'{"type":"tick","pad":"') - len(b'"}\n'))
        self.assertIsNone(items[1])

    def test_oversized_record_fails_when_crossing_read_contains_newline(self):
        frame = self._frame(EVENT_RECORD_BYTES + 1)
        blocks = self._chunks(frame[:-11]) + [frame[-11:]]
        _, items = self._read_blocks(*blocks)
        self.assertIsInstance(items[0], ProtocolError)
        self.assertEqual(str(items[0]), "Engine record exceeds transport bound")
        self.assertIsNone(items[1])

    def test_multiple_below_limit_records_can_exceed_limit_in_one_read(self):
        first = self._frame(EVENT_RECORD_BYTES - 10)
        second = b'{"type":"done"}\n'
        # Simulate bounded 64 KiB pipe reads. The final read completes a
        # near-limit first record and also contains a second valid record, so
        # the combined pending buffer exceeds the per-record limit.
        blocks = self._chunks(first[:-10]) + [first[-10:] + second]
        _, items = self._read_blocks(*blocks)
        self.assertEqual(len(items), 3)
        self.assertEqual(len(items[0]["pad"]),
                         EVENT_RECORD_BYTES - 10 - len(b'{"type":"tick","pad":"') - len(b'"}\n'))
        self.assertEqual(items[1], {"type": "done"})
        self.assertIsNone(items[2])

    def test_oversized_incomplete_suffix_is_checked_after_complete_frames(self):
        incomplete = self._frame(EVENT_RECORD_BYTES + 2)[:-1]
        _, items = self._read_blocks(*self._chunks(b'{"type":"done"}\n' + incomplete))
        self.assertEqual(items[0], {"type": "done"})
        self.assertIsInstance(items[1], ProtocolError)
        self.assertEqual(str(items[1]), "Engine record exceeds transport bound")
        self.assertIsNone(items[2])


if __name__ == "__main__":
    unittest.main()
