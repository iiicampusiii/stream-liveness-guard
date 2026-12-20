"""stream-liveness-guard: fail fast on stalled model streams."""

from .guard import (
    Diagnostic,
    StreamCeiling,
    StreamError,
    StreamIncomplete,
    StreamNoFirstByte,
    StreamStalled,
    StreamGuard,
    classify_chunk,
    watch_stream,
)
from .threaded import ThreadedStream

__version__ = "1.0.0"

__all__ = [
    "Diagnostic",
    "StreamCeiling",
    "StreamError",
    "StreamIncomplete",
    "StreamNoFirstByte",
    "StreamStalled",
    "StreamGuard",
    "ThreadedStream",
    "classify_chunk",
    "watch_stream",
]