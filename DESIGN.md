# DESIGN — stream-liveness-guard

## Problem

Streaming clients need to answer one question: "is this stream still working?"
The current answers are wrong in both directions. A wall-clock watchdog kills a
stream that is still producing (Hermes #159376 measured reasoning pauses of up
to 23.3 s and killed them). A client with no idle bound waits ten minutes on a
dead stream (Hermes #128167 measured ~610 s). And a default of
`request_timeout=None` removes the bound entirely (LangChain #35597).

## What this does

`stream_liveness` watches a stream of chunks and distinguishes three states:

1. **Substantive progress** — any line that is not a comment or whitespace.
2. **Silence** — no chunk at all.
3. **Keepalive** — SSE comments (`: ping`) and whitespace-only chunks. These
   are explicitly *not* progress unless the caller opts in with
   `require_progress=False`.

It enforces three bounded rules:

- **TTFB** — fail if the first byte, or the first substantive chunk, does not
  arrive within `ttfb_timeout`. Zero disables only this check; the ceiling
  still applies.
- **Idle** — fail if there is no substantive progress within `idle_timeout`.
  The clock resets on progress, never on wall-clock start.
- **Ceiling** — fail after an absolute `ceiling` regardless of progress, so a
  stream that trickles forever cannot run unbounded.

It provides:

- `StreamGuard` — a pure, clock-injectable state machine. Deterministic tests,
  no sleeping, no threads.
- `watch_stream()` — a lazy wrapper for iterables that observe gaps between
  chunks.
- `ThreadedStream` — reads the source on a daemon thread and feeds the guard
  there, so the idle clock tracks production, not consumption. A source that
  blocks inside `next()` (dead socket read) is interrupted instead of hanging
  the process. `close()` is best-effort; a source blocked in a read may not
  stop immediately.
- A CLI that reads stdin (from a duplicated raw fd) and prints a JSON report,
  with exit codes 0/2/3/4/5/6 for clean/usage error/stalled/incomplete/
  ceiling/no-first-byte. It never waits for EOF once a deadline fires.
- Redacted diagnostics: counts, timings, last progress offset, keepalive count.
  Chunk content is never stored or printed.
- Empty and `None` chunks are ignored: they carry no progress and do not reset
  any clock. The finish marker must be a standalone `[DONE]` line, not a
  substring.

## What it does NOT do

- It does **not** retry. Retry policy belongs to the caller (see `retry-budget`);
  this project fails fast with a typed error and a diagnostic so the caller can
  decide.
- It does **not** decide whether a stream is semantically complete. It only
  notices a standalone `[DONE]` line for the CLI's optional `--require-finish`
  check; it does not validate `finish_reason` or tool-call integrity.
- It does **not** fix the upstream provider, the proxy, or the model.
- It does **not** proxy, parse SSE semantics beyond comment detection, or
  interpret delta semantics.
- It does **not** make network calls, and it has no runtime dependencies.

## Why the fix is honest

The guard never invents progress. It only observes chunks that were actually
delivered, and it fails with a diagnostic that records what arrived and what
did not. A healthy stream with long reasoning pauses passes because the idle
clock is anchored to the last substantive chunk; a dead stream fails fast
because no chunk moves that anchor. The behavior is proven by a regression test
that runs the naive wall-clock pattern and the guard on the same input: the
naive one kills a healthy stream at 40 s, the guard delivers 4/4 chunks.

Zero-cost: standard library only, no API, no tokens, no services.