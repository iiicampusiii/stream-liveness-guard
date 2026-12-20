# DESCRIPTION.md

## About text (GitHub description)

Fail fast when a model or HTTP stream stops making substantive progress: progress-aware idle, TTFB and ceiling bounds, hard deadline for blocked iterators, redacted diagnostics. Stdlib-only Python.

## Topics

stream-processing, sse, http-client, resilience, timeouts, llm, observability, python, stdlib

## Pain targeted

Streaming clients either hang forever on a dead connection or kill a stream that is still producing, because they use wall-clock time instead of progress as the signal. Measured evidence: Hermes #159376 (reasoning gaps up to 23.3 s killed by its own defaults of `idle_timeout=12` and `stale_timeout=90`), Hermes #128167 (~610 s on a dead stream), Claude Code #46987 and #33949 (no idle bound / waits forever), OpenAI Codex #18960 (stream closed before completion), LangChain #35597 (`request_timeout=None` hangs silently).

## What it is not

Not a retry library, not a proxy, not a semantic completion validator, not a
provider fix. It fails fast with a typed error and a redacted diagnostic so the
caller can decide what to do next.