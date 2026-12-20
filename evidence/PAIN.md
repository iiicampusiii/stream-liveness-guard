# PAIN — streaming clients hang or kill healthy streams

One sentence: **a stream that stops delivering substantive progress is either
hung on forever or killed by a wall clock that also fires on healthy reasoning
pauses, and the client only finds out minutes later.**

All issues below are open at the time of writing. Comment counts and dates are
from the GitHub API on 2026-12-20.

## 1. anthropics/claude-code #46987 — "Stream idle timeout - partial response received"
https://github.com/anthropics/claude-code/issues/46987
Open, created 2026-04-12, last updated 2026-11-20, 184 comments.

Issue body, verbatim:

> "Claude shows API Error: Stream idle timeout - partial response received after stuck in between tool calls"

Top comment, 2026-04-13 by apolmig, verbatim:

> "same, whole day with claude code, burning tokens as crazy and time out"

## 2. anthropics/claude-code #33949 — "SSE streaming hangs indefinitely (no timeout)"
https://github.com/anthropics/claude-code/issues/33949
Open, created 2026-03-13, 40 comments.

Issue body, verbatim:

> "There is no client-side timeout or heartbeat detection, so the process waits forever for events that will never arrive."

The same report states: "The hang frequency has been **increasing** over time:
rare in fall 2025, now ~10-15% of prompts per hour."

## 3. openai/codex #18960 — "websocket closed by server before response.completed"
https://github.com/openai/codex/issues/18960
Open, created 2026-04-22, 65 comments.

Issue body, verbatim:

> "While a response is streaming, the app starts reconnecting multiple times and then fails with: `stream disconnected before completion: websocket closed by server before response.completed`"

Reporter's expected behavior, verbatim:

> "The stream should stay connected until the response is fully completed, or the app should recover transparently without losing the response."

## 4. NousResearch/hermes-agent #128167 — "stream_drop + turn-liveness watchdog hangs ~610s"
https://github.com/NousResearch/hermes-agent/issues/128167
Open, created 2026-09-29, 1 comment.

Issue body, verbatim:

> "the underlying instrumentation shows the turn-liveness watchdog hanging **~610s (10 minutes)** while the stream reader sits in `receiving stream response` — i.e. a dead TCP stream is not detected for 10 minutes."

Expected behavior, verbatim:

> "A dropped/EOF stream with no `finish_reason` should raise promptly (bounded by a read/idle timeout) and fall through to the retry path that already exists."

## 5. NousResearch/hermes-agent #159376 — "watchdogs kill healthy reasoning streams"
https://github.com/NousResearch/hermes-agent/issues/159376
Open, created 2026-11-23, 2 comments.

Issue body, verbatim:

> "a reasoning model that is **visibly making progress** is killed by two watchdogs that only look at the clock"

Measured evidence in the same report: "**max 23.3 s**" between reasoning bursts,
and "a normal pause between reasoning bursts is not treated as a dead connection."

Expected behavior, verbatim:

> "A stream that keeps delivering model progress is not killed as stale; a normal pause between reasoning bursts is not treated as a dead connection."

## 6. langchain-ai/langchain #35597 — "request_timeout=None disables SDK timeout, causing infinite hangs"
https://github.com/langchain-ai/langchain/issues/35597
Open, created 2026-03-06, 9 comments.

Issue title, verbatim:

> "ChatOpenAI/ChatAnthropic: request_timeout=None (default) disables SDK timeout, causing infinite hangs"

Issue body, verbatim:

> "No error — the process hangs silently. When hitting a network issue or server-side delay, the HTTP request blocks indefinitely with no timeout."

## Why these are one problem

Every report is the same failure at a different layer: the client treats
*wall-clock time* as the signal for a dead stream. Time is not progress.
A model can be silent for 23.3 seconds while reasoning (Hermes #159376), a
TCP stream can die with no error and no bytes (claude-code #46987,
codex #18960, hermes #128167), and a default of `timeout=None` removes the
bound entirely (langchain #35597). The result is the same user-visible
outcome: a turn that stalls, burns tokens, and either hangs or dies after a
fixed wall-clock interval.

The fix has to live in the streaming client, where the chunks are visible:
measure idle time against the last *substantive* chunk, keep an absolute
ceiling, fail fast with a redacted diagnostic, and expose a hard deadline
for sources that block inside `next()`.