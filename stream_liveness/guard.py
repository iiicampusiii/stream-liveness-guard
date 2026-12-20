"""Progress-aware liveness guard for streaming model and HTTP responses.

Standard library only. No network calls, no tokens, no runtime cost.

A stream is healthy when it delivers substantive progress. Keepalives, SSE
comments and whitespace-only chunks are not progress. A wall-clock watchdog
cannot tell the difference, so it kills a healthy reasoning pause or waits
ten minutes on a dead connection. This guard measures idle time against the
last substantive chunk and fails fast with a redacted diagnostic.
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from typing import Callable, Iterable, Iterator, Optional

__all__ = [
    "Diagnostic",
    "StreamCeiling",
    "StreamError",
    "StreamIncomplete",
    "StreamNoFirstByte",
    "StreamStalled",
    "StreamGuard",
    "classify_chunk",
    "watch_stream",
]

KIND_DATA = "data"
KIND_KEEPALIVE = "keepalive"
KIND_EMPTY = "empty"


class StreamError(RuntimeError):
    """Base class for every guarded-stream failure."""

    code = "stream_error"

    def __init__(self, diagnostic: "Diagnostic"):
        self.diagnostic = diagnostic
        super().__init__(diagnostic.message)


class StreamStalled(StreamError):
    code = "stream_stalled"


class StreamCeiling(StreamError):
    code = "stream_ceiling"


class StreamNoFirstByte(StreamError):
    code = "stream_no_first_byte"


class StreamIncomplete(StreamError):
    code = "stream_incomplete"


@dataclass(frozen=True)
class Diagnostic:
    """A redacted, machine-readable description of a stream failure.

    Never contains chunk content: only counts, timings and the last progress
    offset, so a failure report cannot leak a prompt or a completion.
    """

    code: str
    message: str
    chunks: int
    bytes: int
    elapsed_seconds: float
    idle_seconds: float
    first_byte_at: Optional[float]
    last_progress_at: Optional[float]
    last_progress_chunk: Optional[int]
    keepalives: int
    finish_marker_seen: bool = False

    def to_json(self) -> str:
        return json.dumps(
            {
                "code": self.code,
                "message": self.message,
                "chunks": self.chunks,
                "bytes": self.bytes,
                "elapsed_seconds": round(self.elapsed_seconds, 3),
                "idle_seconds": round(self.idle_seconds, 3),
                "last_progress_chunk": self.last_progress_chunk,
                "keepalives": self.keepalives,
                "finish_marker_seen": self.finish_marker_seen,
            },
            sort_keys=True,
        )


def _chunk_size(chunk: object) -> int:
    if isinstance(chunk, (bytes, bytearray, memoryview)):
        return len(chunk)
    if isinstance(chunk, str):
        return len(chunk)
    try:
        return len(chunk)  # type: ignore[arg-type]
    except TypeError:
        return len(str(chunk))


def _is_empty(chunk: object) -> bool:
    if chunk is None:
        return True
    return _chunk_size(chunk) == 0


def _as_text(chunk: object) -> str:
    if isinstance(chunk, (bytes, bytearray, memoryview)):
        return bytes(chunk).decode("utf-8", errors="replace")
    return str(chunk)


def _default_progress(chunk: object) -> bool:
    """True when any non-empty line is not an SSE comment.

    A chunk may contain several lines (buffered socket reads), so a leading
    comment alone must not hide data that follows on a later line.
    """
    for line in _as_text(chunk).splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith(":"):
            continue
        return True
    return False


def classify_chunk(
    chunk: object,
    predicate: Optional[Callable[[object], bool]] = None,
) -> tuple[bool, str]:
    """Return ``(is_progress, kind)`` for one chunk.

    ``kind`` is ``data`` for substantive content, ``keepalive`` for chunks
    that are only comments/whitespace, and ``empty`` for zero-length input.
    """
    if _is_empty(chunk):
        return False, KIND_EMPTY
    if predicate is None:
        predicate = _default_progress
    if predicate(chunk):
        return True, KIND_DATA
    return False, KIND_KEEPALIVE


def _has_done_marker(chunk: object) -> bool:
    """True when a chunk contains a standalone ``[DONE]`` line."""
    return any(
        line.strip() == "[DONE]" for line in _as_text(chunk).splitlines()
    )


class StreamGuard:
    """Track progress in a stream and fail fast when it stops.

    Args:
        idle_timeout: seconds with no substantive progress before failure.
        ceiling: absolute seconds from the first call before failure.
        ttfb_timeout: seconds allowed for the first byte and for the first
            substantive chunk. Zero disables the TTFB check but the ceiling
            still applies.
        require_progress: when True (default), keepalives do not reset the
            idle clock. When False, any non-empty byte resets it.
        clock: injectable clock, defaults to ``time.monotonic``.
        predicate: optional callable replacing the default progress test.
    """

    def __init__(
        self,
        idle_timeout: float = 48.0,
        ceiling: float = 1500.0,
        ttfb_timeout: float = 120.0,
        require_progress: bool = True,
        clock: Callable[[], float] = time.monotonic,
        predicate: Optional[Callable[[object], bool]] = None,
    ):
        if idle_timeout <= 0:
            raise ValueError("idle_timeout must be > 0")
        if ceiling <= 0:
            raise ValueError("ceiling must be > 0")
        if ttfb_timeout < 0:
            raise ValueError("ttfb_timeout must be >= 0")
        self.idle_timeout = float(idle_timeout)
        self.ceiling = float(ceiling)
        self.ttfb_timeout = float(ttfb_timeout)
        self.require_progress = bool(require_progress)
        self._clock = clock
        self._predicate = predicate or _default_progress
        self._start = self._clock()
        self._chunks = 0
        self._bytes = 0
        self._keepalives = 0
        self._first_byte_at: Optional[float] = None
        self._last_any_at: Optional[float] = None
        self._last_progress_at: Optional[float] = None
        self._last_progress_chunk: Optional[int] = None
        self.finish_marker_seen = False

    # -- introspection --------------------------------------------------
    @property
    def chunks(self) -> int:
        return self._chunks

    @property
    def bytes(self) -> int:
        return self._bytes

    @property
    def keepalives(self) -> int:
        return self._keepalives

    @property
    def last_progress_chunk(self) -> Optional[int]:
        return self._last_progress_chunk

    def elapsed(self) -> float:
        return self._clock() - self._start

    def time_until_idle(self) -> float:
        """Seconds left before the idle limit trips (never negative)."""
        now = self._clock()
        ref = self._reference(now)
        if ref is None:
            return self.idle_timeout
        return max(0.0, self.idle_timeout - (now - ref))

    def _reference(self, now: float) -> Optional[float]:
        if self.require_progress:
            if self._last_progress_at is not None:
                return self._last_progress_at
            return self._first_byte_at
        return self._last_any_at

    def _diagnostic(self, code: str, message: str) -> Diagnostic:
        now = self._clock()
        ref = self._reference(now)
        idle = 0.0 if ref is None else max(0.0, now - ref)
        return Diagnostic(
            code=code,
            message=message,
            chunks=self._chunks,
            bytes=self._bytes,
            elapsed_seconds=now - self._start,
            idle_seconds=idle,
            first_byte_at=self._first_byte_at,
            last_progress_at=self._last_progress_at,
            last_progress_chunk=self._last_progress_chunk,
            keepalives=self._keepalives,
            finish_marker_seen=self.finish_marker_seen,
        )

    def _check(self, now: float) -> None:
        if now - self._start > self.ceiling:
            raise StreamCeiling(
                self._diagnostic(
                    "stream_ceiling",
                    f"stream exceeded its {self.ceiling:g}s ceiling",
                )
            )
        if self._first_byte_at is None:
            if self.ttfb_timeout > 0 and now - self._start > self.ttfb_timeout:
                raise StreamNoFirstByte(
                    self._diagnostic(
                        "stream_no_first_byte",
                        "no byte arrived within ttfb_timeout",
                    )
                )
            return
        if (
            self.require_progress
            and self._last_progress_at is None
            and self.ttfb_timeout > 0
            and now - self._first_byte_at > self.ttfb_timeout
        ):
            raise StreamNoFirstByte(
                self._diagnostic(
                    "stream_no_first_byte",
                    "no substantive progress within ttfb_timeout",
                )
            )
        ref = self._reference(now)
        if ref is not None and now - ref > self.idle_timeout:
            raise StreamStalled(
                self._diagnostic(
                    "stream_stalled",
                    "no substantive progress for "
                    f"{now - ref:.1f}s (idle_timeout={self.idle_timeout:g}s)",
                )
            )

    # -- public API ------------------------------------------------------
    def feed(self, chunk: object) -> None:
        """Observe one chunk. Raises the matching StreamError on failure.

        Empty and ``None`` chunks are ignored: they carry no progress and
        must not reset any clock.
        """
        if chunk is None or _is_empty(chunk):
            return
        now = self._clock()
        if now - self._start > self.ceiling:
            raise StreamCeiling(
                self._diagnostic(
                    "stream_ceiling",
                    f"stream exceeded its {self.ceiling:g}s ceiling",
                )
            )
        if self._first_byte_at is None and self.ttfb_timeout > 0:
            if now - self._start > self.ttfb_timeout:
                raise StreamNoFirstByte(
                    self._diagnostic(
                        "stream_no_first_byte",
                        "first byte arrived after ttfb_timeout",
                    )
                )
        is_progress, _kind = classify_chunk(chunk, self._predicate)
        if (
            self._first_byte_at is not None
            and is_progress
            and self._last_progress_at is None
            and self.ttfb_timeout > 0
            and now - self._first_byte_at > self.ttfb_timeout
        ):
            raise StreamNoFirstByte(
                self._diagnostic(
                    "stream_no_first_byte",
                    "first substantive chunk arrived after ttfb_timeout",
                )
            )
        self._chunks += 1
        self._bytes += _chunk_size(chunk)
        if self._first_byte_at is None:
            self._first_byte_at = now
        self._last_any_at = now
        if is_progress:
            self._last_progress_at = now
            self._last_progress_chunk = self._chunks
        else:
            self._keepalives += 1
        if _has_done_marker(chunk):
            self.finish_marker_seen = True
        self._check(now)

    def check(self) -> None:
        """Re-evaluate the current clock without new input."""
        self._check(self._clock())

    def diagnostic(self, code: str, message: str) -> Diagnostic:
        """Build a diagnostic without raising (for external watchers)."""
        return self._diagnostic(code, message)

    def finish(self) -> Diagnostic:
        """Check the current state and return a clean-end diagnostic.

        Raises if the stream is already past its ceiling, so a success path
        cannot report completion after the ceiling.
        """
        self._check(self._clock())
        return self._diagnostic("stream_complete", "stream ended")


def watch_stream(source: Iterable[object], **guard_options) -> Iterator[object]:
    """Yield chunks from *source*, raising on stall or ceiling.

    Limitation: this wrapper observes gaps *between* chunks. If the source
    blocks inside ``next()`` (for example a dead socket read), it cannot
    interrupt that read. Use :class:`stream_liveness.ThreadedStream` when a
    hard deadline is required.
    """
    guard = StreamGuard(**guard_options)
    for chunk in source:
        guard.feed(chunk)
        yield chunk
    guard.finish()