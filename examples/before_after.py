#!/usr/bin/env python3
"""Demonstrate the failure the guard prevents.

The naive pattern (one wall-clock deadline from the start) kills a stream
that is still making progress. The guard distinguishes progress from
silence and passes the same stream.

Exit 0 only when the naive watchdog fails AND the guard passes.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from stream_liveness.guard import watch_stream


class FakeClock:
    def __init__(self, start: float = 0.0):
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def naive_stream(source, deadline: float, clock):
    start = clock()
    for chunk in source:
        if clock() - start > deadline:
            raise RuntimeError(
                f"naive watchdog killed the stream at {clock() - start:.1f}s"
            )
        yield chunk


def main() -> int:
    print("clock: injected fake clock (deterministic, simulated seconds)")
    chunks = [b'data: reasoning delta\n'] * 4
    clock = FakeClock()

    def dying_source():
        for chunk in chunks:
            clock.advance(20)  # healthy 20s gaps, naive deadline 30s
            yield chunk

    naive_failed = False
    try:
        list(naive_stream(dying_source(), deadline=30, clock=clock))
    except RuntimeError as exc:
        naive_failed = True
        print(f"naive wall-clock watchdog: FAILED ({exc})")

    clock2 = FakeClock()

    def healthy_source():
        for chunk in chunks:
            clock2.advance(20)
            yield chunk

    passed = list(
        watch_stream(
            healthy_source(),
            idle_timeout=48,
            ttfb_timeout=120,
            clock=clock2,
        )
    )
    guard_ok = len(passed) == len(chunks)
    print(f"progress-aware guard: {'PASSED' if guard_ok else 'FAILED'} "
          f"({len(passed)}/{len(chunks)} chunks delivered)")
    return 0 if naive_failed and guard_ok else 1


if __name__ == "__main__":
    sys.exit(main())