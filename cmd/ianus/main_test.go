package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/journal"
	"github.com/xiaolai/ianus-go/pkg/runtime"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func writeFakeACP(t *testing.T, emitChunk bool, chunkText string, stopReason string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "fake-acp.sh")
	var chunkLine string
	if emitChunk {
		chunkLine = `printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"%s","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"` + chunkText + `"}}}}\n' "$sid"`
	}
	script := `#!/bin/sh
n=0
sid=""
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([^,}]*\).*/\1/p')
      printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentInfo":{"name":"fake","version":"1"},"agentCapabilities":{}}}\n' "$id"
      ;;
    *'"method":"session/new"'*)
      n=$((n + 1))
      sid="s-$$-$n"
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([^,}]*\).*/\1/p')
      printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"%s"}}\n' "$id" "$sid"
      ;;
    *'"method":"session/prompt"'*)
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([^,}]*\).*/\1/p')
      ` + chunkLine + `
      printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"` + stopReason + `"}}\n' "$id"
      ;;
    *'"method":"session/close"'*)
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([^,}]*\).*/\1/p')
      printf '{"jsonrpc":"2.0","id":%s,"result":{}}\n' "$id"
      ;;
  esac
done
`
	if err := os.WriteFile(path, []byte(script), 0o700); err != nil { //nolint:gosec // executable test script
		t.Fatalf("write fake-acp: %v", err)
	}
	return path
}

func seedStaleJournal(t *testing.T, home string) {
	t.Helper()
	ctx := context.Background()
	st, err := journal.Open(filepath.Join(home, "runtime.db"), journal.Options{})
	if err != nil {
		t.Fatalf("journal.Open: %v", err)
	}
	defer func() { _ = st.Close() }()
	_, _ = st.RegisterAccountTx(ctx, journal.AccountRecord{
		AccountID: "acct-stale", Provider: "agy", IsolationMode: journal.IsolationIsolated,
		ProfileDir: filepath.Join(home, "engines", "agy", "acct-stale"), AuthState: journal.AuthLoggedIn,
	}, nil)
	_, _ = st.UpsertServer(ctx, journal.ServerRecord{
		ServerID: "srv-stale", Dialect: "acp-v1", Provider: "agy", AccountID: "acct-stale",
		IsolationScope: "isolated:acct-stale", State: journal.ServerReady, PID: 999991, PGID: 999991, OSStartTime: 1,
	})
	_, _ = st.CreateSession(ctx, journal.SessionRecord{
		SessionID: "sess-stale", ServerID: "srv-stale", AccountID: "acct-stale", Provider: "agy",
		Dialect: "acp-v1", AccountGeneration: 1, IsolationMode: journal.IsolationIsolated, CWD: home, State: journal.SessionActive,
	})
	var d [32]byte
	_, _ = st.CreateTurn(ctx, journal.TurnRecord{
		TurnID: "turn-stale", SessionID: "sess-stale", ServerID: "srv-stale", AccountID: "acct-stale",
		AccountGeneration: 1, Principal: "p", RequestID: "r1", RequestDigest: d, State: journal.TurnRunning,
	})
	_, _ = st.AcquireLease(ctx, journal.LeaseRecord{
		LeaseID: "lease-stale", ServerID: "srv-stale", TurnID: "turn-stale",
		PID: 999991, PGID: 999991, OSStartTime: 1, LockKey: "server:stale", Status: journal.LeaseStatusActive,
	})
	_, _ = st.CommitActivity(ctx, journal.ActivityRecord{
		ServerID: "srv-stale", SessionID: "sess-stale", TurnID: "turn-stale", AccountID: "acct-stale",
		Provider: "agy", Dialect: "acp-v1", Level: journal.LevelL1, Kind: string(activity.KindMessageDelta),
		Payload: json.RawMessage(`{"text":"stale-delta"}`),
	}, nil)
}

func TestRunCLIHelpExitsZero(t *testing.T) {
	for _, args := range [][]string{
		{"--help"},
		{"-h"},
		{"help"},
		{"run", "--help"},
		{"ps", "--help"},
		{"tail", "--help"},
		{"replay", "--help"},
		{"cancel", "--help"},
		{"doctor", "--help"},
		{"account", "--help"},
		{"account", "list", "--help"},
		{"account", "register", "--help"},
		{"account", "logout", "--help"},
		{"account", "quarantine", "--help"},
		{"probe", "--help"},
		{"sync", "--help"},
		{"daemon", "--help"},
		{"journal", "--help"},
		{"journal", "prune", "--help"},
	} {
		var stdout, stderr bytes.Buffer
		if err := runCLI(args, &stdout, &stderr); err != nil {
			t.Fatalf("runCLI(%v) returned err=%v stderr=%q", args, err, stderr.String())
		}
		if stdout.Len() == 0 {
			t.Fatalf("runCLI(%v) wrote empty stdout; expected usage on stdout", args)
		}
		if stderr.Len() != 0 {
			t.Fatalf("runCLI(%v) unexpectedly wrote to stderr: %q", args, stderr.String())
		}
	}
}

func TestRunCLIVersion(t *testing.T) {
	for _, args := range [][]string{{"version"}, {"--version"}, {"-v"}} {
		var stdout, stderr bytes.Buffer
		if err := runCLI(args, &stdout, &stderr); err != nil {
			t.Fatalf("runCLI(%v) returned err=%v stderr=%q", args, err, stderr.String())
		}
		want := "ianus 1.0.1\n"
		if stdout.String() != want {
			t.Fatalf("runCLI(%v) stdout=%q want=%q", args, stdout.String(), want)
		}
	}
}

func TestRunCLIReadOnlyInspectionAndNonMutation(t *testing.T) {
	home := t.TempDir()
	emptyHome := t.TempDir()

	// Empty doctor --json must emit "active_leases":[] (never null).
	var stdout, stderr bytes.Buffer
	if err := runCLI([]string{"doctor", "--home", emptyHome, "--json"}, &stdout, &stderr); err != nil {
		t.Fatalf("doctor --json: %v stderr=%q", err, stderr.String())
	}
	if !strings.Contains(stdout.String(), `"active_leases":[]`) {
		t.Fatalf("expected active_leases:[] in doctor JSON, got %s", stdout.String())
	}

	// Seed stale active lease + running turn; read-only commands must NOT reconcile/mutate.
	seedStaleJournal(t, home)
	for _, sub := range [][]string{
		{"doctor", "--home", home, "--json"},
		{"doctor", "--home", home},
		{"ps", "--home", home, "--json"},
		{"ps", "--home", home},
		{"replay", "--home", home, "--json"},
		{"replay", "--home", home, "--level", "1"},
		{"tail", "--home", home},
	} {
		stdout.Reset()
		stderr.Reset()
		if err := runCLI(sub, &stdout, &stderr); err != nil {
			t.Fatalf("runCLI(%v): %v stderr=%q", sub, err, stderr.String())
		}
		if sub[0] == "ps" && len(sub) == 3 {
			out := stdout.String()
			if !strings.Contains(out, "auth=logged_in") || !strings.Contains(out, "mode=isolated") {
				t.Fatalf("expected stringified enums in ps text output, got %q", out)
			}
		}
		if sub[0] == "replay" && len(sub) == 4 && sub[3] == "--json" {
			if !strings.Contains(stdout.String(), "stale-delta") {
				t.Fatalf("expected seeded activity in replay JSON, got %q", stdout.String())
			}
		}
	}

	// Verify SQLite stayed untouched (SkipStartupReconcile=true).
	st, err := journal.Open(filepath.Join(home, "runtime.db"), journal.Options{})
	if err != nil {
		t.Fatalf("reopen journal: %v", err)
	}
	defer func() { _ = st.Close() }()
	leases, err := st.ListActiveLeases(context.Background())
	if err != nil || len(leases) != 1 {
		t.Fatalf("read-only CLI mutated active leases: leases=%+v err=%v", leases, err)
	}
	turn, err := st.GetTurn(context.Background(), "turn-stale")
	if err != nil || state.TurnState(turn.State) != state.TurnRunning {
		t.Fatalf("read-only CLI mutated stale turn: turn=%+v err=%v", turn, err)
	}
}

func TestRunCLIRunSummaryAndErrors(t *testing.T) {
	home := t.TempDir()
	fakeACP := writeFakeACP(t, true, "hello-summary", "end_turn")

	var stdout, stderr bytes.Buffer
	err := runCLI([]string{"run", "--home", home, "--provider", "agy", "--account", "a1", "--mode", "isolated", "--binary", fakeACP, "say hi"}, &stdout, &stderr)
	if err != nil {
		t.Fatalf("run failed: %v stderr=%q", err, stderr.String())
	}
	out := stdout.String()
	if !strings.Contains(out, "state=completed") || !strings.Contains(out, "hello-summary") {
		t.Fatalf("expected state=completed and summary in stdout, got %q", out)
	}

	// cancel must fail closed with an actionable daemon socket error when no daemon runs.
	stdout.Reset()
	stderr.Reset()
	if err := runCLI([]string{"cancel", "--home", home, "--turn", "t-1"}, &stdout, &stderr); err == nil || !strings.Contains(err.Error(), "cannot connect to daemon socket") {
		t.Fatalf("expected daemon socket error from cancel, got %v", err)
	}

	// Invalid inputs fail cleanly.
	for _, args := range [][]string{
		{},
		{"unknown-cmd"},
		{"ps", "extra"},
		{"doctor", "extra"},
		{"replay", "extra"},
		{"replay", "--home", home, "--level", "9"},
		{"cancel", "--home", home},
		{"run", "--home", home},
		{"run", "--home", home, "--provider", "bogus", "hi"},
		{"run", "--home", home, "--mode", "bogus", "hi"},
	} {
		stdout.Reset()
		stderr.Reset()
		if err := runCLI(args, &stdout, &stderr); err == nil {
			t.Fatalf("expected error for %v", args)
		}
	}

	// test collectTurnDeltas fallback directly when Summary is empty.
	cfg := runtime.DefaultConfig()
	cfg.HomeDir = home
	cfg.SkipStartupReconcile = true
	rt, err := runtime.Open(context.Background(), cfg)
	if err != nil {
		t.Fatalf("runtime.Open: %v", err)
	}
	defer closeRuntime(context.Background(), rt)
	hist, sub, err := rt.SubscribeFrom(context.Background(), 0, activity.Filter{MaxLevel: activity.LevelL1, Kinds: []activity.Kind{activity.KindMessageDelta}})
	if err != nil || len(hist) == 0 {
		sub.Close()
		t.Fatalf("expected committed delta in history, len=%d err=%v", len(hist), err)
	}
	sub.Close()
	got := collectTurnDeltas(context.Background(), rt, hist[0].SessionID, hist[0].TurnID)
	if got != "hello-summary" {
		t.Fatalf("collectTurnDeltas = %q, want hello-summary", got)
	}

	// Verify tail --follow drains live subscription and exits cleanly on ctx cancel.
	ctx, cancel := context.WithCancel(context.Background())
	stdout.Reset()
	stderr.Reset()
	done := make(chan error, 1)
	go func() {
		done <- streamActivities(ctx, "tail", []string{"--home", home, "--follow", "--json"}, &stdout, &stderr, true)
	}()
	time.Sleep(40 * time.Millisecond)
	cancel()
	select {
	case fErr := <-done:
		if fErr != nil {
			t.Fatalf("tail --follow err: %v", fErr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("tail --follow did not exit after ctx cancel")
	}
	if !strings.Contains(stdout.String(), "hello-summary") {
		t.Fatalf("expected historical event before follow wait, got %q", stdout.String())
	}

	// Sanity check account import used by compiled JSON output.
	var _ account.Account
}

func TestCLIBinarySmokeAndModeMismatch(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "ianus")
	build := exec.Command("go", "build", "-o", bin, ".") //nolint:gosec // builds test binary from current package
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build failed: %v\n%s", err, out)
	}

	home := t.TempDir()
	fakeACP := writeFakeACP(t, false, "", "cancelled")

	// --help exits 0 as a real binary too.
	if out, err := exec.Command(bin, "doctor", "--help").CombinedOutput(); err != nil { //nolint:gosec // test binary built above
		t.Fatalf("doctor --help failed: %v\n%s", err, out)
	}

	// Cancelled turn exits non-zero in text and JSON mode.
	out, err := exec.Command(bin, "run", "--home", home, "--provider", "agy", "--account", "acct-1", "--mode", "isolated", "--binary", fakeACP, "hello").CombinedOutput() //nolint:gosec // test binary built above
	if err == nil || !strings.Contains(string(out), "cancelled") {
		t.Fatalf("expected non-zero cancelled exit in text mode, got err=%v out=%q", err, out)
	}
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
		t.Fatalf("expected TurnCancelled, got %s", res.State.String())
	}
	if !strings.Contains(string(stdout), `"state":"cancelled"`) {
		t.Fatalf("expected stringified turn state JSON, got %s", stdout)
	}

	// Mode mismatch fails closed.
	out, err = exec.Command(bin, "run", "--home", home, "--provider", "agy", "--account", "acct-1", "--mode", "native", "--binary", fakeACP, "hello").CombinedOutput() //nolint:gosec // test binary built above
	if err == nil || !strings.Contains(string(out), "already registered with mode isolated") {
		t.Fatalf("expected mode mismatch failure, got err=%v out=%q", err, out)
	}
}
