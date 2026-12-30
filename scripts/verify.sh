#!/usr/bin/env bash
set -euo pipefail

export PATH="/opt/homebrew/bin:/usr/local/go/bin:$HOME/go/bin:$PATH"

FAST=0
SKIP_LINT=0
LIVE=0

for arg in "$@"; do
  case "$arg" in
    --fast) FAST=1 ;;
    --skip-lint) SKIP_LINT=1 ;;
    --live) LIVE=1 ;;
    -h|--help)
      echo "usage: $0 [--fast] [--skip-lint] [--live]"
      exit 0
      ;;
    *)
      echo "unknown option: $arg" >&2
      exit 2
      ;;
  esac
done

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd -- "$SCRIPT_DIR/.." && pwd)"
cd "$REPO_ROOT"

echo "[1/8] gofmt check"
UNFORMATTED="$(gofmt -l .)"
if [[ -n "$UNFORMATTED" ]]; then
  echo "unformatted Go files:" >&2
  echo "$UNFORMATTED" >&2
  exit 1
fi

echo "[2/8] go vet ./..."
go vet ./...

if [[ "$SKIP_LINT" -eq 0 ]]; then
  echo "[3/8] golangci-lint run ./..."
  if ! command -v golangci-lint >/dev/null 2>&1; then
    echo "golangci-lint not found on PATH (pass --skip-lint only on hosts without it)" >&2
    exit 1
  fi
  golangci-lint run ./...
else
  echo "[3/8] golangci-lint skipped (--skip-lint)"
fi

echo "[4/8] go test -race -count=1 ./..."
go test -race -count=1 ./...

if [[ "$FAST" -eq 0 ]]; then
  echo "[5/8] fuzz smoke (3s each)"
  go test -run=^$ -fuzz=^FuzzFramer$ -fuzztime=3s ./pkg/rpc
  go test -run=^$ -fuzz=^FuzzRedactText$ -fuzztime=3s ./pkg/activity
  go test -run=^$ -fuzz=^FuzzIPCFramer$ -fuzztime=3s ./pkg/ipc
  go test -run=^$ -fuzz=^FuzzQuotaParsers$ -fuzztime=3s ./pkg/quota
  go test -run=^$ -fuzz=^FuzzSyncPolicyAndScan$ -fuzztime=3s ./pkg/sync
  go test -run=^$ -fuzz=^FuzzACPMapper$ -fuzztime=3s ./pkg/dialect/acp
  go test -run=^$ -fuzz=^FuzzCodexAppMapper$ -fuzztime=3s ./pkg/dialect/codexapp
else
  echo "[5/8] fuzz smoke skipped (--fast)"
fi

echo "[6/8] external consumer and contrib modules"
(
  cd "$REPO_ROOT/tests/consumer"
  go vet ./...
  go test -race -count=1 ./...
)
(
  cd "$REPO_ROOT/contrib/jetstream"
  go vet ./...
  go test -race -count=1 ./...
)
(
  cd "$REPO_ROOT/contrib/cliproxy"
  go vet ./...
  go test -race -count=1 ./...
)

echo "[7/8] Windows cross-compile check (GOOS=windows GOARCH=amd64)"
GOOS=windows GOARCH=amd64 go build ./...
(
  cd "$REPO_ROOT/contrib/jetstream"
  GOOS=windows GOARCH=amd64 go build ./...
)
(
  cd "$REPO_ROOT/contrib/cliproxy"
  GOOS=windows GOARCH=amd64 go build ./...
)

if [[ "$FAST" -eq 0 ]]; then
  echo "[8/8] govulncheck ./..."
  if command -v govulncheck >/dev/null 2>&1; then
    govulncheck ./...
    (cd "$REPO_ROOT/contrib/jetstream" && govulncheck ./...)
    (cd "$REPO_ROOT/contrib/cliproxy" && govulncheck ./...)
  else
    echo "govulncheck not installed; skipped"
  fi
else
  echo "[8/8] govulncheck skipped (--fast)"
fi

if [[ "$LIVE" -eq 1 ]]; then
  echo "[live] go test -tags=live -v ./tests/conformance/..."
  go test -tags=live -v ./tests/conformance/...
fi

echo "verify: passed"
