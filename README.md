# ianus-go

Go Agent Process Runtime & Activity Stream.

## Repository Layout

Tracked top-level entries are kept strictly minimal:

```text
pkg/       # exported Go SDK packages (activity, rpc, runtime, state, ...)
internal/  # private helpers and fault-injection harnesses (testserver, testutil)
tests/     # conformance (live tag) and independent consumer module (tests/consumer)
scripts/   # verify.sh — single verification entry point
cmd/       # (future) CLI entrypoint (cmd/ianus)
```

Run `./scripts/verify.sh` (`--fast`, `--skip-lint`, `--live`) to verify formatting, vetting, linting (`depguard`), race tests (`goleak`), fuzz smoke tests, external consumer isolation, and `govulncheck`.
