# Security Policy

## Scope

This is a small, dependency-free library and CLI. It performs no network calls
and stores no chunk content. The main security-relevant properties are:

- No secrets, tokens or credentials are read, stored or printed.
- Diagnostics are redacted by construction: counts, timings and offsets only.
- The CLI reads stdin and writes a JSON report to stdout; it does not execute
  input.
- The threaded reader runs the source on a daemon thread and closes it on
  failure when it can. Use the context manager or `close()` when abandoning
  iteration; a source blocked inside a read may not stop immediately.

## Reporting

Report vulnerabilities privately to the repository owner through GitHub's
private vulnerability reporting. Do not open a public issue for a security
report.

Include a minimal reproduction, the guard configuration, and the observed
behavior. Redact any prompt or completion content before sharing.

## Supported versions

Only the current major version receives fixes.