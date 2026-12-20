# Contributing

Contributions are welcome when they keep the project small, standard-library-only,
and honest about what it does and does not do.

## Ground rules

- English-only in code, docs, tests, commit messages and artifacts.
- No secrets, tokens, emails, private IPs, home paths or chat ids in any tracked
  file, including git history.
- No new runtime dependencies. The project is zero-cost by design.
- Every behavior change needs a test that fails before the change and passes
  after it. Show the failing case in the pull request.
- Do not weaken a test to make it pass. If a test is wrong, say why and replace it.

## Development

```bash
python3 -m unittest discover -s tests -t . -v
```

The suite must pass with exit code 0 and must not touch the network.

## Reporting a bug

Include the guard configuration (`idle_timeout`, `ceiling`, `ttfb_timeout`,
`require_progress`), the kind of stream (bytes or str, SSE or raw), whether the
source blocked inside `next()`, and the diagnostic JSON if you have it. Do not
include prompt or completion content; the diagnostic is designed to be content-free.