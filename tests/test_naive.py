"""Regression proof: the naive wall-clock pattern kills healthy streams."""

import unittest

from stream_liveness.guard import StreamStalled, watch_stream


class FakeClock:
    def __init__(self, start: float = 0.0):
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def naive_stream(source, deadline: float, clock):
    """The buggy pattern: one deadline from the start, no progress awareness."""
    start = clock()
    for chunk in source:
        if clock() - start > deadline:
            raise RuntimeError(
                f"naive watchdog killed the stream at {clock() - start:.1f}s"
            )
        yield chunk


class NaiveRegressionTests(unittest.TestCase):
    def test_naive_kills_healthy_stream_but_guard_does_not(self):
        chunks = [b'data: reasoning delta\n'] * 4

        clock = FakeClock()

        def dying_source():
            for chunk in chunks:
                clock.advance(20)  # healthy 20s gaps, 30s naive deadline
                yield chunk

        with self.assertRaises(RuntimeError):
            list(naive_stream(dying_source(), deadline=30, clock=clock))

        clock2 = FakeClock()

        def healthy_source():
            for chunk in chunks:
                clock2.advance(20)
                yield chunk

        out = list(
            watch_stream(
                healthy_source(),
                idle_timeout=48,
                ttfb_timeout=120,
                clock=clock2,
            )
        )
        self.assertEqual(len(out), 4)


if __name__ == "__main__":
    unittest.main()