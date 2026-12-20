"""Threaded stream reader with a hard deadline for blocked iterators."""

from __future__ import annotations

import queue
import threading
from typing import Iterable, Iterator, Optional

from .guard import StreamError, StreamGuard, StreamStalled

__all__ = ["ThreadedStream"]


class ThreadedStream:
    """Consume an iterable on a daemon thread and enforce a hard deadline.

    The reader thread feeds the guard, so the deadline tracks production, not
    consumption: a stalled source raises even if the consumer is slow, and a
    source that blocks inside ``next()`` cannot hang the process forever.
    ``close()`` is best-effort: a source blocked in a read may not stop
    immediately, so use the context manager and let process exit reclaim it.

    Example:
        >>> with ThreadedStream(source(), idle_timeout=5) as stream:
        ...     for chunk in stream:
        ...         handle(chunk)
    """

    def __init__(self, source: Iterable[object], **guard_options):
        self._source = source
        self._guard = StreamGuard(**guard_options)
        self._queue: "queue.Queue[tuple[str, object]]" = queue.Queue(maxsize=128)
        self._stop = threading.Event()
        self._closed = False
        self._error: Optional[BaseException] = None
        self.complete = False
        self._thread = threading.Thread(target=self._pump, daemon=True)
        self._thread.start()

    def _pump(self) -> None:
        try:
            for chunk in self._source:
                if self._stop.is_set():
                    return
                try:
                    self._guard.feed(chunk)
                except StreamError as exc:
                    self._error = exc
                    self._closed = True
                    self._queue.put(("error", exc))
                    return
                while not self._stop.is_set():
                    try:
                        self._queue.put(("chunk", chunk), timeout=0.1)
                        break
                    except queue.Full:
                        continue
            self.complete = True
            self._queue.put(("done", None))
        except BaseException as exc:  # noqa: BLE001 - surfaced to consumer
            self._error = exc
            self._closed = True
            self._queue.put(("error", exc))

    def __iter__(self) -> Iterator[object]:
        return self

    @property
    def guard(self) -> StreamGuard:
        return self._guard

    def __next__(self) -> object:
        if self._closed:
            if self._error is not None:
                raise self._error
            raise StopIteration
        wait = min(5.0, self._guard.time_until_idle() + 0.25)
        try:
            kind, payload = self._queue.get(timeout=max(0.05, wait))
        except queue.Empty:
            self._closed = True
            self._stop.set()
            try:
                self._guard.check()
            except StreamError:
                raise
            raise StreamStalled(
                self._guard.diagnostic("stream_stalled", "no chunk arrived")
            )
        if kind == "chunk":
            return payload
        if kind == "done":
            self._closed = True
            try:
                self._guard.check()
            except StreamError:
                raise
            raise StopIteration
        self._closed = True
        raise payload  # type: ignore[misc]

    def close(self) -> None:
        """Ask the source to stop. Best-effort; see the class docstring."""
        self._closed = True
        self._stop.set()
        close = getattr(self._source, "close", None)
        if callable(close):
            try:
                close()
            except Exception:  # noqa: BLE001 - best effort
                pass

    def __enter__(self) -> "ThreadedStream":
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:  # noqa: BLE001 - interpreter shutdown
            pass