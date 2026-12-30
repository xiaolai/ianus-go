package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xiaolai/ianus-go/pkg/runtime"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func TestCLISmoke(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "ianus")
	build := exec.Command("go", "build", "-o", bin, ".") //nolint:gosec // builds test binary from current package
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build failed: %v\n%s", err, out)
	}

	home := t.TempDir()

	// doctor --json
	out, err := exec.Command(bin, "doctor", "--home", home, "--json").CombinedOutput() //nolint:gosec // test binary built above
	if err != nil {
		t.Fatalf("doctor failed: %v\n%s", err, out)
	}
	var doc runtime.DoctorReport
	if err := json.Unmarshal(out, &doc); err != nil {
		t.Fatalf("doctor invalid JSON: %v\n%s", err, out)
	}
	if doc.Version != runtime.Version || doc.HomeDir != home {
		t.Fatalf("unexpected doctor report: %+v", doc)
	}

	// ps --json
	out, err = exec.Command(bin, "ps", "--home", home, "--json").CombinedOutput() //nolint:gosec // test binary built above
	if err != nil {
		t.Fatalf("ps failed: %v\n%s", err, out)
	}
	var ps struct {
		Accounts []any `json:"accounts"`
		Servers  []any `json:"servers"`
	}
	if err := json.Unmarshal(out, &ps); err != nil {
		t.Fatalf("ps invalid JSON: %v\n%s", err, out)
	}

	// replay --json (empty journal succeeds cleanly)
	out, err = exec.Command(bin, "replay", "--home", home, "--json").CombinedOutput() //nolint:gosec // test binary built above
	if err != nil {
		t.Fatalf("replay failed: %v\n%s", err, out)
	}
	if strings.TrimSpace(string(out)) != "" {
		t.Fatalf("expected empty replay output, got %q", out)
	}

	// tail (empty journal exits 0)
	if out, err := exec.Command(bin, "tail", "--home", home).CombinedOutput(); err != nil { //nolint:gosec // test binary built above
		t.Fatalf("tail failed: %v\n%s", err, out)
	}

	// Invalid args and missing turn exit non-zero cleanly.
	for _, args := range [][]string{
		{},
		{"bogus"},
		{"cancel", "--home", home},
		{"cancel", "--home", home, "--turn", "missing"},
		{"run", "--home", home},
		{"replay", "--home", home, "--level", "9"},
	} {
		cmd := exec.Command(bin, args...) //nolint:gosec // test binary built above
		if out, err := cmd.CombinedOutput(); err == nil {
			t.Fatalf("expected non-zero exit for args %v, got output %q", args, out)
		}
	}

	// Cross-process cancel must fail closed with an explicit unsupported error.
	out, err = exec.Command(bin, "cancel", "--home", home, "--turn", "t-1").CombinedOutput() //nolint:gosec // test binary built above
	if err == nil || !strings.Contains(string(out), "unsupported") {
		t.Fatalf("expected explicit unsupported error from cancel, got err=%v out=%q", err, out)
	}
}

func TestCLIRunModeMismatchAndNonCompletedExit(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "ianus")
	build := exec.Command("go", "build", "-o", bin, ".") //nolint:gosec // builds test binary from current package
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build failed: %v\n%s", err, out)
	}

	fakeACP := filepath.Join(t.TempDir(), "fake-acp.sh")
	script := `#!/bin/sh
n=0
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([^,}]*\).*/\1/p')
      printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentInfo":{"name":"fake","version":"1"},"agentCapabilities":{}}}\n' "$id"
      ;;
    *'"method":"session/new"'*)
      n=$((n + 1))
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([^,}]*\).*/\1/p')
      printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"s-%s-%s"}}\n' "$id" "$$" "$n"
      ;;
    *'"method":"session/prompt"'*)
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([^,}]*\).*/\1/p')
      printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"cancelled"}}\n' "$id"
      ;;
  esac
done
`
	if err := os.WriteFile(fakeACP, []byte(script), 0o700); err != nil { //nolint:gosec // executable test wrapper script
		t.Fatalf("write fake-acp: %v", err)
	}

	home := t.TempDir()
	// First run creates acct-1 in isolated mode; cancelled stopReason must exit non-zero (text mode).
	out, err := exec.Command(bin, "run", "--home", home, "--provider", "agy", "--account", "acct-1", "--mode", "isolated", "--binary", fakeACP, "hello").CombinedOutput() //nolint:gosec // test binary built above
	if err == nil || !strings.Contains(string(out), "cancelled") {
		t.Fatalf("expected non-zero cancelled exit in text mode, got err=%v out=%q", err, out)
	}

	// JSON mode must also exit non-zero while still emitting valid TurnResult JSON.
	cmd := exec.Command(bin, "run", "--home", home, "--provider", "agy", "--account", "acct-1", "--mode", "isolated", "--binary", fakeACP, "--json", "hello") //nolint:gosec // test binary built above
	stdout, jErr := cmd.Output()
	if jErr == nil {
		t.Fatalf("expected non-zero exit in json mode, stdout=%q", stdout)
	}
	var res runtime.TurnResult
	if uErr := json.Unmarshal(stdout, &res); uErr != nil {
		t.Fatalf("invalid JSON stdout: %v (%q)", uErr, stdout)
	}
	if res.State != state.TurnCancelled {
		t.Fatalf("expected TurnCancelled, got %d", res.State)
	}

	// Requesting --mode native for existing isolated account must fail closed.
	out, err = exec.Command(bin, "run", "--home", home, "--provider", "agy", "--account", "acct-1", "--mode", "native", "--binary", fakeACP, "hello").CombinedOutput() //nolint:gosec // test binary built above
	if err == nil || !strings.Contains(string(out), "already registered with mode isolated") {
		t.Fatalf("expected mode mismatch failure, got err=%v out=%q", err, out)
	}
}
