//go:build unix

package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/ipc"
	"github.com/xiaolai/ianus-go/pkg/journal"
	"github.com/xiaolai/ianus-go/pkg/runtime"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func shortDaemonSocket(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "idmn-")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "d.sock")
	if len(sock) > ipc.MaxSocketPathBytes {
		t.Fatalf("socket path %d bytes exceeds %d: %s", len(sock), ipc.MaxSocketPathBytes, sock)
	}
	return sock
}

func writeCancellableFakeACP(t *testing.T, startedFile string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "fake-acp-cancel.sh")
	script := `#!/bin/sh
n=0
sid=""
prompt_id=""
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([^,}]*\).*/\1/p')
      printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentInfo":{"name":"fake-cancel","version":"1"},"agentCapabilities":{}}}\n' "$id"
      ;;
    *'"method":"session/new"'*)
      n=$((n + 1))
      sid="s-$$-$n"
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([^,}]*\).*/\1/p')
      printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"%s"}}\n' "$id" "$sid"
      ;;
    *'"method":"session/prompt"'*)
      prompt_id=$(printf '%s' "$line" | sed -n 's/.*"id":\([^,}]*\).*/\1/p')
      printf 'started\n' > "` + startedFile + `"
      ;;
    *'"method":"session/cancel"'*)
      if [ -n "$prompt_id" ]; then
        printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"cancelled"}}\n' "$prompt_id"
        prompt_id=""
      fi
      ;;
    *'"method":"session/close"'*)
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([^,}]*\).*/\1/p')
      printf '{"jsonrpc":"2.0","id":%s,"result":{}}\n' "$id"
      ;;
  esac
done
`
	if err := os.WriteFile(path, []byte(script), 0o700); err != nil { //nolint:gosec // executable test script
		t.Fatalf("write fake cancellable acp: %v", err)
	}
	return path
}

func TestDaemonIPCAndCrossProcessCancel(t *testing.T) {
	home := t.TempDir()
	sock := shortDaemonSocket(t)
	startedFile := filepath.Join(t.TempDir(), "prompt.started")
	fakeACP := writeCancellableFakeACP(t, startedFile)

	cfg := runtime.DefaultConfig()
	cfg.HomeDir = home
	cfg.DBPath = filepath.Join(home, "runtime.db")
	cfg.BinaryOverrides = map[account.Provider]string{account.ProviderAgy: fakeACP}
	cfg.KillGrace = 200 * time.Millisecond

	rt, err := runtime.Open(context.Background(), cfg)
	if err != nil {
		t.Fatalf("runtime.Open: %v", err)
	}
	defer closeRuntime(context.Background(), rt)

	if _, err := rt.RegisterAccount(context.Background(), runtime.RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "d-acct-1",
			Provider:  account.ProviderAgy,
			Mode:      state.IsolationIsolated,
			AuthState: state.AuthLoggedIn,
		},
	}); err != nil {
		t.Fatalf("RegisterAccount: %v", err)
	}
	sess, err := rt.OpenSession(context.Background(), runtime.OpenSessionRequest{
		AccountID:  "d-acct-1",
		CWD:        home,
		ServerOpts: runtime.ServerOptions{CWD: home, BinaryPath: fakeACP},
	})
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}

	dCtx, dCancel := context.WithCancel(context.Background())
	pr, pw := io.Pipe()
	dDone := make(chan error, 1)
	go func() {
		defer func() { _ = pw.Close() }()
		dDone <- serveDaemon(dCtx, rt, sock, cfg.DBPath, home, state.IsolationIsolated, true, pw)
	}()

	readyLine, err := bufio.NewReader(pr).ReadString('\n')
	if err != nil {
		dCancel()
		t.Fatalf("read daemon ready line: %v", err)
	}
	var ready struct {
		OK      bool   `json:"ok"`
		Socket  string `json:"socket"`
		Version string `json:"version"`
	}
	if err := json.Unmarshal([]byte(readyLine), &ready); err != nil || !ready.OK || ready.Version != "1.0.0" || ready.Socket != sock {
		dCancel()
		t.Fatalf("unexpected ready JSON %q err=%v", readyLine, err)
	}

	cliCtx, cliCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cliCancel()
	cli, err := ipc.Dial(cliCtx, sock)
	if err != nil {
		dCancel()
		t.Fatalf("ipc.Dial: %v", err)
	}
	defer func() { _ = cli.Close() }()

	ping, err := cli.Ping(cliCtx)
	if err != nil || !ping.OK || ping.Version != "1.0.0" {
		dCancel()
		t.Fatalf("Ping = (%+v, %v)", ping, err)
	}
	ps, err := cli.PS(cliCtx)
	if err != nil || len(ps.Accounts) != 1 || len(ps.Servers) != 1 {
		dCancel()
		t.Fatalf("PS = (%+v, %v)", ps, err)
	}

	subCtx, subCancel := context.WithCancel(cliCtx)
	defer subCancel()
	sub, err := cli.Subscribe(subCtx, ipc.SubscribeRequest{AfterSeq: 0})
	if err != nil {
		dCancel()
		t.Fatalf("Subscribe: %v", err)
	}
	defer func() { _ = sub.Close() }()

	select {
	case msg, ok := <-sub.Messages():
		if !ok || msg.Event == nil {
			dCancel()
			t.Fatalf("expected event from Subscribe, got ok=%v msg=%+v err=%v", ok, msg, sub.Err())
		}
	case <-cliCtx.Done():
		dCancel()
		t.Fatal("timed out waiting for Subscribe event")
	}

	// Start a blocking turn and cancel it cross-process via `ianus cancel --socket`.
	turnDone := make(chan runtime.TurnResult, 1)
	go func() {
		res, _ := rt.RunTurn(context.Background(), runtime.RunTurnRequest{
			TurnID:    "turn-live-cancel",
			SessionID: sess.SessionID,
			Prompt:    "wait for cancel",
		})
		turnDone <- res
	}()

	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, statErr := os.Stat(startedFile); statErr == nil {
			break
		}
		if time.Now().After(deadline) {
			dCancel()
			t.Fatal("timed out waiting for fake ACP prompt start")
		}
		time.Sleep(10 * time.Millisecond)
	}

	var cOut, cErr bytes.Buffer
	if err := runCLI([]string{"cancel", "--socket", sock, "--turn", "turn-live-cancel", "--json"}, &cOut, &cErr); err != nil {
		dCancel()
		t.Fatalf("cancel CLI failed: %v stderr=%q", err, cErr.String())
	}
	if !strings.Contains(cOut.String(), `"cancelled":true`) {
		dCancel()
		t.Fatalf("expected cancelled:true JSON, got %q", cOut.String())
	}

	select {
	case res := <-turnDone:
		if res.State != state.TurnCancelled {
			dCancel()
			t.Fatalf("turn ended in %s, want cancelled", res.State.String())
		}
	case <-cliCtx.Done():
		dCancel()
		t.Fatal("timed out waiting for cancelled turn")
	}

	// Non-existent turn reports cancelled=false and exits non-zero.
	cOut.Reset()
	cErr.Reset()
	if err := runCLI([]string{"cancel", "--socket", sock, "--turn", "turn-missing", "--json"}, &cOut, &cErr); err == nil {
		dCancel()
		t.Fatal("expected non-zero exit cancelling nonexistent turn")
	}
	if !strings.Contains(cOut.String(), `"cancelled":false`) {
		dCancel()
		t.Fatalf("expected cancelled:false JSON, got %q", cOut.String())
	}

	subCancel()
	_ = sub.Close()
	_ = cli.Close()
	dCancel()
	if err := <-dDone; err != nil {
		t.Fatalf("serveDaemon exited with error: %v", err)
	}
	if _, err := os.Lstat(sock); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected daemon socket removed on shutdown, lstat err=%v", err)
	}
}

func TestDaemonCLISocketTooLong(t *testing.T) {
	home := t.TempDir()
	longSock := filepath.Join(home, strings.Repeat("a", 120), "ianus.sock")
	var stdout, stderr bytes.Buffer
	err := runCLI([]string{"daemon", "--home", home, "--socket", longSock}, &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "103-byte limit") {
		t.Fatalf("expected socket length error, got %v", err)
	}
}

func TestCancelFailsClosedWithoutDaemonSocket(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing.sock")
	var stdout, stderr bytes.Buffer
	err := runCLI([]string{"cancel", "--socket", missing, "--turn", "t-1"}, &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "ianus daemon") {
		t.Fatalf("expected actionable missing daemon error, got %v", err)
	}
}

func TestCmdJournalPruneDryRunAndCompact(t *testing.T) {
	ctx := context.Background()
	missingDB := filepath.Join(t.TempDir(), "missing.db")
	var stdout, stderr bytes.Buffer
	err := runCLI([]string{"journal", "prune", "--db", missingDB, "--dry-run"}, &stdout, &stderr)
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("dry-run on missing DB err = %v, want os.ErrNotExist", err)
	}
	if _, statErr := os.Stat(missingDB); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("dry-run unexpectedly created DB: %v", statErr)
	}

	home := t.TempDir()
	dbPath := filepath.Join(home, "runtime.db")
	st, err := journal.Open(dbPath, journal.Options{})
	if err != nil {
		t.Fatalf("journal.Open: %v", err)
	}
	// Seed 4 unreferenced activities (seq 1..4).
	for i := 0; i < 4; i++ {
		if _, err := st.CommitActivity(ctx, journal.ActivityRecord{
			Level:   0,
			Kind:    "note",
			Payload: json.RawMessage(`{"i":1}`),
		}, nil); err != nil {
			t.Fatalf("CommitActivity %d: %v", i, err)
		}
	}
	if err := st.Close(); err != nil {
		t.Fatalf("store.Close: %v", err)
	}

	// Dry-run must report projection and leave DB unchanged (compacted=false).
	stdout.Reset()
	stderr.Reset()
	if err := runCLI([]string{"journal", "prune", "--db", dbPath, "--before-seq", "4", "--keep-min-rows", "1", "--dry-run", "--compact", "--json"}, &stdout, &stderr); err != nil {
		t.Fatalf("journal prune --dry-run: %v stderr=%q", err, stderr.String())
	}
	var dryRes struct {
		DryRun            bool  `json:"dry_run"`
		ActivitiesDeleted int64 `json:"activities_deleted"`
		Compacted         bool  `json:"compacted"`
	}
	if err := json.Unmarshal(stdout.Bytes(), &dryRes); err != nil {
		t.Fatalf("unmarshal dry-run JSON %q: %v", stdout.String(), err)
	}
	if !dryRes.DryRun || dryRes.ActivitiesDeleted != 3 || dryRes.Compacted {
		t.Fatalf("unexpected dry-run result: %+v", dryRes)
	}

	// Verify all 4 rows remain after dry-run.
	stRO, err := journal.OpenReadOnly(dbPath, journal.Options{})
	if err != nil {
		t.Fatalf("OpenReadOnly: %v", err)
	}
	maxLevel := uint8(2)
	rows, err := stRO.ReadFrom(ctx, 0, journal.ActivityFilter{MaxLevel: &maxLevel}, 100)
	_ = stRO.Close()
	if err != nil || len(rows) != 4 {
		t.Fatalf("dry-run mutated DB: len=%d err=%v", len(rows), err)
	}

	// Real prune + compact deletes seq 1..3 and retains seq 4.
	stdout.Reset()
	stderr.Reset()
	if err := runCLI([]string{"journal", "prune", "--db", dbPath, "--before-seq", "4", "--keep-min-rows", "1", "--compact", "--json"}, &stdout, &stderr); err != nil {
		t.Fatalf("journal prune: %v stderr=%q", err, stderr.String())
	}
	var realRes struct {
		DryRun            bool   `json:"dry_run"`
		ActivitiesDeleted int64  `json:"activities_deleted"`
		FirstRemainingSeq uint64 `json:"first_remaining_seq"`
		Compacted         bool   `json:"compacted"`
	}
	if err := json.Unmarshal(stdout.Bytes(), &realRes); err != nil {
		t.Fatalf("unmarshal prune JSON %q: %v", stdout.String(), err)
	}
	if realRes.DryRun || realRes.ActivitiesDeleted != 3 || realRes.FirstRemainingSeq != 4 || !realRes.Compacted {
		t.Fatalf("unexpected prune result: %+v", realRes)
	}

	// Invalid flags return exit code 2.
	var ec *exitCodeError
	for _, bad := range [][]string{
		{"journal"},
		{"journal", "bogus"},
		{"journal", "prune", "--older-than", "-1m"},
		{"journal", "prune", "--keep-min-rows", "-1"},
	} {
		stdout.Reset()
		stderr.Reset()
		err := runCLI(bad, &stdout, &stderr)
		if !errors.As(err, &ec) || ec.code != 2 {
			t.Fatalf("bad args %v expected exitCodeError(2), got %v", bad, err)
		}
	}
}
