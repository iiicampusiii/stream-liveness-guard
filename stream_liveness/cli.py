"""Command-line liveness watcher: read a stream from stdin and report it.

Exit codes:
    0  clean end
    2  usage error (argparse)
    3  stalled (no substantive progress within idle_timeout)
    4  incomplete (--require-finish and no standalone [DONE] marker)
    5  ceiling exceeded
    6  no first byte / no substantive progress within ttfb
"""

from __future__ import annotations

import argparse
import json
import os
import sys

from .guard import StreamError
from .threaded import ThreadedStream

EXIT_CODES = {
    "stream_stalled": 3,
    "stream_incomplete": 4,
    "stream_ceiling": 5,
    "stream_no_first_byte": 6,
}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="stream-liveness",
        description=(
            "Watch a stream for substantive progress and fail fast when it "
            "stalls, instead of hanging or being killed by a wall clock."
        ),
    )
    parser.add_argument(
        "--idle",
        type=float,
        default=48.0,
        help="seconds with no substantive progress before failure (default: 48)",
    )
    parser.add_argument(
        "--ceiling",
        type=float,
        default=1500.0,
        help="absolute seconds before failure (default: 1500)",
    )
    parser.add_argument(
        "--ttfb",
        type=float,
        default=120.0,
        help="seconds allowed for the first byte (default: 120; 0 disables TTFB)",
    )
    parser.add_argument(
        "--allow-keepalive-only",
        action="store_true",
        help="treat keepalives as progress (default: they are not)",
    )
    parser.add_argument(
        "--require-finish",
        action="store_true",
        help="exit 4 if no standalone [DONE] marker is seen",
    )
    return parser


def _is_empty(chunk: object) -> bool:
    if chunk is None:
        return True
    try:
        return len(chunk) == 0  # type: ignore[arg-type]
    except TypeError:
        return False


def _size(chunk: object) -> int:
    if isinstance(chunk, (bytes, bytearray, memoryview)):
        return len(chunk)
    if isinstance(chunk, str):
        return len(chunk)
    try:
        return len(chunk)  # type: ignore[arg-type]
    except TypeError:
        return len(str(chunk))


def _report(exc: StreamError, chunks: int, total: int) -> int:
    payload = json.loads(exc.diagnostic.to_json())
    payload.update({"ok": False, "chunks": chunks, "bytes": total})
    print(json.dumps(payload, sort_keys=True))
    return EXIT_CODES.get(exc.diagnostic.code, 3)


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    require_progress = not args.allow_keepalive_only
    # Read from a dup of fd 0 with no buffering: the pump may block in a read,
    # and the CLI must not close stdin on the error path (that can block the
    # exit). The process exit reclaims the descriptor.
    source = os.fdopen(os.dup(0), "rb", buffering=0)
    stream = ThreadedStream(
        source,
        idle_timeout=args.idle,
        ceiling=args.ceiling,
        ttfb_timeout=args.ttfb,
        require_progress=require_progress,
    )
    chunks = 0
    total = 0
    try:
        for chunk in stream:
            if _is_empty(chunk):
                continue
            chunks += 1
            total += _size(chunk)
    except StreamError as exc:
        # Do not close stdin here: the pump may be blocked in a read, and
        # closing a file with a concurrent reader can block the exit. The
        # process exit reclaims the descriptor.
        return _report(exc, chunks, total)

    try:
        diagnostic = stream.guard.finish()
    except StreamError as exc:
        return _report(exc, chunks, total)
    stream.close()

    report = {
        "ok": True,
        "code": "stream_complete",
        "chunks": chunks,
        "bytes": total,
        "elapsed_seconds": round(diagnostic.elapsed_seconds, 3),
        "keepalives": diagnostic.keepalives,
        "finish_marker_seen": diagnostic.finish_marker_seen,
    }
    if args.require_finish and not diagnostic.finish_marker_seen:
        report["ok"] = False
        report["code"] = "stream_incomplete"
        print(json.dumps(report, sort_keys=True))
        return 4
    print(json.dumps(report, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())