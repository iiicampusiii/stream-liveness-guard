"""Tests for the progress-aware guard (state machine, no real waiting)."""

import unittest

from stream_liveness.guard import (
    StreamCeiling,
    StreamGuard,
    StreamNoFirstByte,
    StreamStalled,
    watch_stream,
)


class FakeClock:
    def __init__(self, start: float = 1000.0):
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def make(
    idle_timeout: float = 48.0,
    ceiling: float = 1500.0,
    ttfb_timeout: float = 120.0,
    require_progress: bool = True,
):
    clock = FakeClock()
    guard = StreamGuard(
        idle_timeout=idle_timeout,
        ceiling=ceiling,
        ttfb_timeout=ttfb_timeout,
        require_progress=require_progress,
        clock=clock,
    )
    return guard, clock


class HealthyStreamTests(unittest.TestCase):
    def test_steady_stream_passes(self):
        guard, clock = make(idle_timeout=5, ceiling=1000, ttfb_timeout=60)
        for i in range(20):
            clock.advance(0.5)
            guard.feed(f"data: chunk {i}\n".encode())
        guard.check()
        self.assertEqual(guard.chunks, 20)

    def test_reasoning_bursts_with_23s_gaps_pass(self):
        # Regression: Hermes #159376 measured max 23.3s gaps between reasoning
        # bursts. A wall-clock watchdog kills these; the guard must not.
        guard, clock = make(idle_timeout=48, ceiling=10000, ttfb_timeout=120)
        for _ in range(50):
            clock.advance(23.0)
            guard.feed(b'"type":"reasoning.delta"\n')
        guard.check()
        self.assertEqual(guard.last_progress_chunk, 50)

    def test_keepalives_do_not_count_as_progress(self):
        guard, clock = make(idle_timeout=10, ttfb_timeout=60)
        clock.advance(1)
        guard.feed(b": ping\n")
        clock.advance(11)
        with self.assertRaises(StreamStalled) as ctx:
            guard.check()
        self.assertEqual(ctx.exception.diagnostic.code, "stream_stalled")
        self.assertEqual(guard.keepalives, 1)


class DeadStreamTests(unittest.TestCase):
    def test_dead_stream_fails_fast_with_diagnostic(self):
        guard, clock = make(idle_timeout=48, ttfb_timeout=120)
        clock.advance(1)
        guard.feed(b'data: {"choices":[]}\n')
        clock.advance(47.5)
        guard.check()  # 47.5s idle, still inside the 48s window
        clock.advance(1)
        with self.assertRaises(StreamStalled) as ctx:
            guard.check()
        diag = ctx.exception.diagnostic
        self.assertEqual(diag.chunks, 1)
        self.assertEqual(diag.keepalives, 0)
        self.assertGreater(diag.idle_seconds, 48)
        self.assertEqual(diag.last_progress_chunk, 1)
        self.assertIn('"code": "stream_stalled"', diag.to_json())

    def test_diagnostic_contains_no_chunk_content(self):
        secret = "SUPERSECRETPROMPTSNIFF"
        guard, clock = make(idle_timeout=10, ttfb_timeout=60)
        clock.advance(1)
        guard.feed(secret.encode())
        clock.advance(20)
        with self.assertRaises(StreamStalled) as ctx:
            guard.check()
        self.assertNotIn(secret, ctx.exception.diagnostic.to_json())


class CeilingTests(unittest.TestCase):
    def test_ceiling_stops_slow_progressing_streams(self):
        guard, clock = make(idle_timeout=600, ceiling=100, ttfb_timeout=120)
        with self.assertRaises(StreamCeiling):
            for _ in range(12):
                clock.advance(10)
                guard.feed(b'data: {"choices":[]}\n')


class TfbTests(unittest.TestCase):
    def test_no_bytes_within_ttfb(self):
        guard, clock = make(ttfb_timeout=30, idle_timeout=10)
        clock.advance(31)
        with self.assertRaises(StreamNoFirstByte):
            guard.check()

    def test_first_byte_after_ttfb_is_rejected(self):
        guard, clock = make(ttfb_timeout=5, idle_timeout=100)
        clock.advance(6)
        with self.assertRaises(StreamNoFirstByte):
            guard.feed(b"data: x\n")


class LazinessTests(unittest.TestCase):
    def test_watch_stream_does_not_preread(self):
        consumed = []

        def source():
            for i in range(5):
                consumed.append(i)
                yield f"data: {i}\n".encode()

        clock = FakeClock()
        iterator = watch_stream(
            source(), idle_timeout=100, ttfb_timeout=1000, clock=clock
        )
        self.assertEqual(next(iterator), b"data: 0\n")
        self.assertEqual(consumed, [0])
        iterator.close()


class ClassificationTests(unittest.TestCase):
    def test_classify_kinds(self):
        from stream_liveness.guard import classify_chunk

        self.assertEqual(classify_chunk(b": ping\n"), (False, "keepalive"))
        self.assertEqual(classify_chunk(b"   \n"), (False, "keepalive"))
        self.assertEqual(classify_chunk(b""), (False, "empty"))
        self.assertEqual(classify_chunk(b"data: x\n"), (True, "data"))

    def test_multiline_chunk_with_data_is_progress(self):
        # F3: a buffered read can contain a comment line and a data line.
        from stream_liveness.guard import classify_chunk

        self.assertEqual(
            classify_chunk(b": ping\ndata: hello\n"), (True, "data")
        )


class TtfbAfterKeepaliveTests(unittest.TestCase):
    def test_first_data_after_keepalive_beyond_ttfb_raises(self):
        # F2: a keepalive must not disable TTFB for the first real chunk.
        guard, clock = make(ttfb_timeout=5, idle_timeout=100)
        clock.advance(1)
        guard.feed(b": ping\n")
        clock.advance(6)
        with self.assertRaises(StreamNoFirstByte):
            guard.feed(b"data: x\n")


class CeilingWithTfbDisabledTests(unittest.TestCase):
    def test_ceiling_enforced_when_ttfb_is_zero(self):
        # F4: ttfb=0 disables TTFB only, not the ceiling.
        guard, clock = make(ttfb_timeout=0, ceiling=5, idle_timeout=100)
        clock.advance(6)
        with self.assertRaises(StreamCeiling):
            guard.check()


class DoneMarkerTests(unittest.TestCase):
    def test_done_marker_must_be_standalone(self):
        guard, clock = make(idle_timeout=100, ttfb_timeout=1000)
        guard.feed(b"data: here is a [DONE] inside\n")
        self.assertFalse(guard.finish_marker_seen)
        guard.feed(b"[DONE]\n")
        self.assertTrue(guard.finish_marker_seen)


class EmptyChunkTests(unittest.TestCase):
    def test_empty_chunks_do_not_reset_idle(self):
        # F6: None and b"" are ignored and must not anchor the clock.
        guard, clock = make(idle_timeout=5, ttfb_timeout=100, require_progress=False)
        clock.advance(1)
        guard.feed(b"data: x\n")
        for _ in range(10):
            clock.advance(1)
            guard.feed(b"")
            guard.feed(None)
        with self.assertRaises(StreamStalled):
            guard.check()
        self.assertEqual(guard.chunks, 1)


if __name__ == "__main__":
    unittest.main()