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

echo "[1/7] gofmt check"
UNFORMATTED="$(gofmt -l .)"
if [[ -n "$UNFORMATTED" ]]; then
  echo "unformatted Go files:" >&2
  echo "$UNFORMATTED" >&2
  exit 1
fi

echo "[2/7] go vet ./..."
go vet ./...

if [[ "$SKIP_LINT" -eq 0 ]]; then
  echo "[3/7] golangci-lint run ./..."
  if ! command -v golangci-lint >/dev/null 2>&1; then
    echo "golangci-lint not found on PATH (pass --skip-lint only on hosts without it)" >&2
    exit 1
  fi
  golangci-lint run ./...
else
  echo "[3/7] golangci-lint skipped (--skip-lint)"
fi

echo "[4/7] go test -race -count=1 ./..."
go test -race -count=1 ./...

if [[ "$FAST" -eq 0 ]]; then
  echo "[5/7] fuzz smoke (5s each)"
  go test -run=^$ -fuzz=^FuzzFramer$ -fuzztime=5s ./pkg/rpc
  go test -run=^$ -fuzz=^FuzzRedactText$ -fuzztime=5s ./pkg/activity
else
  echo "[5/7] fuzz smoke skipped (--fast)"
fi

echo "[6/7] external consumer module (tests/consumer)"
(
  cd "$REPO_ROOT/tests/consumer"
  go vet ./...
  go test -race -count=1 ./...
)

if [[ "$FAST" -eq 0 ]]; then
  echo "[7/7] govulncheck ./..."
  if command -v govulncheck >/dev/null 2>&1; then
    govulncheck ./...
  else
    echo "govulncheck not installed; skipped"
  fi
else
  echo "[7/7] govulncheck skipped (--fast)"
fi

if [[ "$LIVE" -eq 1 ]]; then
  echo "[live] go test -tags=live -v ./tests/conformance/..."
  go test -tags=live -v ./tests/conformance/...
fi

echo "verify: passed"
