# stream-liveness-guard

![stream-liveness-guard cover](cover.png)

A stream is healthy when it makes progress, not when the clock says so.
`stream-liveness-guard` watches a stream of chunks, keeps its idle clock on the
last **substantive** chunk, and fails fast with a redacted diagnostic when a
stream stalls — instead of hanging for minutes or being killed by a wall clock
that also fires on healthy reasoning pauses.

## The problem

Streaming clients have two bad answers to "is this stream still working?".
Either they wait forever on a dead connection (Claude Code #46987,
Codex #18960, Hermes #128167 measured ~610 s), or they kill a stream that is
still working: Hermes #159376 measured reasoning pauses of up to 23.3 s and a
wall-clock watchdog killed them anyway. LangChain #35597 shows the extreme:
a default of `request_timeout=None` removes the bound entirely and the process
hangs silently.

The fix belongs where the chunks are visible. This library measures idle time
against real progress, keeps an absolute ceiling, and exposes a hard deadline
for sources that block inside `next()`.

## What it does

- **Progress-aware idle** — the idle clock resets on any substantive chunk,
  never on the start of the stream.
- **Keepalive-aware** — SSE comments (`: ping`) and whitespace-only chunks are
  classified as keepalives and do not reset the idle clock by default.
- **TTFB bound** — fails if the first byte or the first substantive chunk is
  late.
- **Absolute ceiling** — fails after a fixed wall-clock budget regardless of
  progress, so a trickling stream cannot run forever.
- **Hard deadline for blocked sources** — `ThreadedStream` reads on a daemon
  thread and raises the guard error from the consumer, so a dead socket read
  cannot hang the caller.
- **Redacted diagnostics** — counts, timings and the last progress offset only.
  Chunk content is never stored or printed.
- **CLI with exit codes** — 0 clean, 3 stalled, 4 incomplete, 5 ceiling,
  6 no first byte, so automation can react without parsing prose.

## Feature table

| Feature | What it fixes | Covered by |
| --- | --- | --- |
| Progress-aware idle clock | Kills healthy reasoning pauses (Hermes #159376, 23.3 s gaps) | `tests/test_guard.py::test_reasoning_bursts_with_23s_gaps_pass` |
| Keepalive classification | SSE comments masquerading as progress or silence | `tests/test_guard.py::test_keepalives_do_not_count_as_progress` |
| Hard deadline for blocked iterators | Dead socket read hangs the process (Hermes #128167, ~610 s) | `tests/test_threaded.py::test_blocked_source_is_interrupted` |
| TTFB bound | Silent connection with no first byte | `tests/test_guard.py::test_no_bytes_within_ttfb`, `tests/test_cli.py::test_silent_producer_exits_6` |
| Absolute ceiling | Trickling stream runs forever | `tests/test_guard.py::test_ceiling_stops_slow_progressing_streams` |
| Redacted diagnostic | Failure reports leaking prompt/completion content | `tests/test_guard.py::test_diagnostic_contains_no_chunk_content` |
| CLI exit codes | Automation needing a machine-readable result | `tests/test_cli.py` |
| Naive-pattern regression | Wall-clock kill reproduced and fixed | `tests/test_naive.py`, `examples/before_after.py` |

## Install

No runtime dependencies. Python 3.9 or newer.

Run from a checkout (verified):

```bash
python3 -m stream_liveness --help
```

Optional editable install if your environment has pip and a build backend:

```bash
python3 -m pip install -e .
```

## Quick start

CLI — watch a stream on stdin:

```bash
python3 -m stream_liveness --idle 48 --ceiling 1500 < response.sse
echo $?   # 0 clean, 3 stalled, 4 incomplete, 5 ceiling, 6 no first byte
```

Library — guard any iterable:

```python
from stream_liveness import StreamStalled, StreamGuard, watch_stream

guard = StreamGuard(idle_timeout=48, ceiling=1500, ttfb_timeout=120)
try:
    for chunk in watch_stream(response.iter_lines(), idle_timeout=48):
        handle(chunk)
except StreamError as exc:
    print(exc.diagnostic.to_json())
```

Hard deadline for a blocking source:

```python
from stream_liveness import ThreadedStream

with ThreadedStream(source(), idle_timeout=5) as stream:
    for chunk in stream:
        handle(chunk)
```

## Verify

```bash
python3 -m unittest discover -s tests -t . -v
```

Expected: 28 tests, `OK`, exit code 0. The suite takes about 15 seconds and
uses no network.

Before/after proof that the naive pattern fails and the guard passes:

```bash
python3 examples/before_after.py
```

Expected output: the naive watchdog reports `FAILED`, the guard reports
`PASSED (4/4 chunks delivered)`, exit code 0.

## How it works

`StreamGuard` is a pure state machine with an injectable clock. `watch_stream`
observes gaps between chunks; `ThreadedStream` adds a reader thread so a source
that blocks inside `next()` cannot bypass the deadline. Full design and
non-goals: [evidence/DESIGN.md](evidence/DESIGN.md).
Architecture: [ARCHITECTURE.svg](ARCHITECTURE.svg).

## Limits

- It does not retry. Retry policy belongs to the caller.
- It does not decide semantic completeness. The CLI's `--require-finish` only
  looks for a `[DONE]` marker.
- It does not fix the upstream provider, proxy or model.
- It does not interpret SSE beyond comment/keepalive classification.

## License

MIT. See [LICENSE](LICENSE).

iiicamposiii