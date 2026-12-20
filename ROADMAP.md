# ROADMAP

## Shipped (1.0)

- Progress-aware idle detection with injectable clock and deterministic tests.
- Keepalive/empty classification; keepalives do not reset the idle clock.
- TTFB bound and absolute ceiling.
- `ThreadedStream` with a hard deadline for blocked iterators.
- CLI with JSON reports and exit codes 0/3/4/5/6.
- Redacted diagnostics that never contain chunk content.
- Regression test that reproduces the naive wall-clock kill.

## Next

- SSE block parser that understands `event:`/`data:` framing without treating
  comments as data, with a pluggable progress predicate for providers that use
  non-text deltas.
- Optional structured event log (JSONL) for post-mortems, still content-free.
- Examples for common HTTP clients (requests, httpx, openai SDK) with the guard
  wired at the iteration boundary.
- A benchmark comparing detection latency of the idle guard against a
  wall-clock watchdog on synthetic stalls.

## Non-goals

- Retry policy, quota accounting, or provider-specific fixes.
- A proxy or a network service.
- Semantic validation of completions.
- Any runtime dependency or paid API.