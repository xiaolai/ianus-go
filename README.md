# ianus-go

[![Go Reference](https://pkg.go.dev/badge/github.com/xiaolai/ianus-go.svg)](https://pkg.go.dev/github.com/xiaolai/ianus-go)

Go Agent Process Runtime & Activity Stream.

## Installation

Requires Go `1.25+`.

### Go SDK

```bash
go get github.com/xiaolai/ianus-go@v1.1.2
```

### CLI (`ianus`)

```bash
go install github.com/xiaolai/ianus-go/cmd/ianus@v1.1.2
ianus version
```

### Optional Leaf Modules

```bash
go get github.com/xiaolai/ianus-go/contrib/jetstream@v1.1.2
go get github.com/xiaolai/ianus-go/contrib/cliproxy@v1.1.2
```

## Documentation

API reference is published on [pkg.go.dev](https://pkg.go.dev/github.com/xiaolai/ianus-go).

## Repository Layout

Tracked top-level entries are kept strictly minimal:

```text
pkg/       # exported Go SDK packages (activity, rpc, runtime, state, ...)
internal/  # private helpers and fault-injection harnesses (testserver, testutil)
tests/     # conformance (live tag) and independent consumer module (tests/consumer)
contrib/   # optional standalone leaf modules (jetstream, cliproxy)
scripts/   # verify.sh — single verification entry point
cmd/       # thin CLI entrypoint (cmd/ianus)
```

Run `./scripts/verify.sh` (`--fast`, `--skip-lint`, `--live`) to verify formatting, vetting, linting (`depguard`), race tests (`goleak`), fuzz smoke tests, external consumer isolation, and `govulncheck`.

## License

[ISC](LICENSE) © 2026 Xiaolai Li.
