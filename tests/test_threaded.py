"""Tests for the threaded reader, including a blocked source."""

import time
import unittest

from stream_liveness.guard import StreamStalled
from stream_liveness.threaded import ThreadedStream


class ThreadedStreamTests(unittest.TestCase):
    def test_slow_but_progressing_stream_passes(self):
        def source():
            for i in range(20):
                time.sleep(0.05)
                yield f"data: {i}\n".encode()

        with ThreadedStream(
            source(), idle_timeout=2, ceiling=30, ttfb_timeout=5
        ) as stream:
            chunks = list(stream)
        self.assertEqual(len(chunks), 20)
        self.assertTrue(stream.complete)

    def test_blocked_source_is_interrupted(self):
        def source():
            yield b"data: start\n"
            time.sleep(30)
            yield b"data: never\n"

        started = time.monotonic()
        with self.assertRaises(StreamStalled):
            for _ in ThreadedStream(
                source(), idle_timeout=0.5, ceiling=30, ttfb_timeout=5
            ):
                pass
        elapsed = time.monotonic() - started
        self.assertGreaterEqual(elapsed, 0.4)
        self.assertLess(elapsed, 5)

    def test_source_exception_propagates(self):
        def source():
            yield b"data: one\n"
            raise RuntimeError("boom")

        with self.assertRaises(RuntimeError):
            list(ThreadedStream(source(), idle_timeout=5, ttfb_timeout=5))

    def test_slow_consumer_does_not_trigger_stall_while_source_produces(self):
        # F7: the guard is fed by the reader, so consumption latency is not
        # mistaken for a stalled stream.
        def source():
            for i in range(60):
                time.sleep(0.1)
                yield f"data: {i}\n".encode()

        stream = ThreadedStream(source(), idle_timeout=1, ceiling=30, ttfb_timeout=5)
        try:
            time.sleep(1.5)
            chunks = list(stream)
            self.assertGreaterEqual(len(chunks), 10)
        finally:
            stream.close()

    def test_source_error_is_sticky(self):
        # F8: a source error stays the terminal error; no retry as stall.
        def source():
            yield b"data: one\n"
            raise RuntimeError("boom")

        stream = ThreadedStream(source(), idle_timeout=5, ttfb_timeout=5)
        with self.assertRaises(RuntimeError):
            next(stream)
        with self.assertRaises(RuntimeError):
            next(stream)


if __name__ == "__main__":
    unittest.main()