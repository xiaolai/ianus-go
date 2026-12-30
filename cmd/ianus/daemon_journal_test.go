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
	"sync/atomic"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/ipc"
	"github.com/xiaolai/ianus-go/pkg/journal"
	"github.com/xiaolai/ianus-go/pkg/runtime"
	"github.com/xiaolai/ianus-go/pkg/state"
	ianussync "github.com/xiaolai/ianus-go/pkg/sync"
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

func TestDaemonRunSocketAndCrossProcessCancel(t *testing.T) {
	home := t.TempDir()
	sock := shortDaemonSocket(t)
	startedFile := filepath.Join(t.TempDir(), "run-prompt.started")
	fakeACP := writeCancellableFakeACP(t, startedFile)

	cfg := runtime.DefaultConfig()
	cfg.HomeDir = home
	cfg.DBPath = filepath.Join(home, "runtime.db")
	cfg.KillGrace = 200 * time.Millisecond
	rt, err := runtime.Open(context.Background(), cfg)
	if err != nil {
		t.Fatalf("runtime.Open: %v", err)
	}
	defer closeRuntime(context.Background(), rt)

	dCtx, dCancel := context.WithCancel(context.Background())
	pr, pw := io.Pipe()
	dDone := make(chan error, 1)
	go func() {
		defer func() { _ = pw.Close() }()
		dDone <- serveDaemon(dCtx, rt, sock, cfg.DBPath, home, state.IsolationIsolated, true, pw)
	}()
	if _, err := bufio.NewReader(pr).ReadString('\n'); err != nil {
		dCancel()
		t.Fatalf("read daemon ready line: %v", err)
	}

	cliCtx, cliCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cliCancel()
	cli, err := ipc.Dial(cliCtx, sock)
	if err != nil {
		dCancel()
		t.Fatalf("ipc.Dial: %v", err)
	}
	defer func() { _ = cli.Close() }()

	sub, err := cli.Subscribe(cliCtx, ipc.SubscribeRequest{
		Kinds: []string{string(activity.KindTurnStarted)},
	})
	if err != nil {
		dCancel()
		t.Fatalf("Subscribe: %v", err)
	}
	defer func() { _ = sub.Close() }()

	type runOut struct {
		err error
		out string
	}
	runDone := make(chan runOut, 1)
	go func() {
		var rOut, rErr bytes.Buffer
		rErrVal := runCLI([]string{
			"run", "--socket", sock, "--home", home,
			"--provider", "agy", "--account", "r-acct-1",
			"--binary", fakeACP, "--json", "wait-for-cancel",
		}, &rOut, &rErr)
		runDone <- runOut{err: rErrVal, out: rOut.String()}
	}()

	var liveTurnID string
	for liveTurnID == "" {
		select {
		case msg, ok := <-sub.Messages():
			if !ok {
				dCancel()
				t.Fatalf("subscription closed before turn.started: %v", sub.Err())
			}
			if msg.Event != nil && msg.Event.TurnID != "" {
				liveTurnID = msg.Event.TurnID
			}
		case <-cliCtx.Done():
			dCancel()
			t.Fatal("timed out waiting for turn.started event")
		}
	}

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
	if err := runCLI([]string{"cancel", "--socket", sock, "--turn", liveTurnID, "--json"}, &cOut, &cErr); err != nil {
		dCancel()
		t.Fatalf("cancel CLI failed: %v stderr=%q", err, cErr.String())
	}
	if !strings.Contains(cOut.String(), `"cancelled":true`) {
		dCancel()
		t.Fatalf("expected cancelled:true, got %q", cOut.String())
	}

	select {
	case rr := <-runDone:
		if rr.err == nil || !strings.Contains(rr.err.Error(), "cancelled") {
			dCancel()
			t.Fatalf("expected run --socket cancelled error, got err=%v out=%q", rr.err, rr.out)
		}
		if !strings.Contains(rr.out, `"state":"cancelled"`) {
			dCancel()
			t.Fatalf("expected cancelled state JSON, got %q", rr.out)
		}
	case <-cliCtx.Done():
		dCancel()
		t.Fatal("timed out waiting for run --socket to return")
	}

	_ = sub.Close()
	_ = cli.Close()
	dCancel()
	if err := <-dDone; err != nil {
		t.Fatalf("serveDaemon: %v", err)
	}
}

func TestRunAutoDelegatesToDefaultDaemonSocket(t *testing.T) {
	home, err := os.MkdirTemp("", "iaut-")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(home) })

	fakeACP := writeFakeACP(t, true, "via-daemon", "end_turn")
	cfg := runtime.DefaultConfig()
	cfg.HomeDir = home
	cfg.DBPath = filepath.Join(home, "runtime.db")
	rt, err := runtime.Open(context.Background(), cfg)
	if err != nil {
		t.Fatalf("runtime.Open: %v", err)
	}
	defer closeRuntime(context.Background(), rt)

	sock := defaultDaemonSocket(home)
	if len(sock) > ipc.MaxSocketPathBytes {
		t.Fatalf("default sock too long for test: %d", len(sock))
	}

	dCtx, dCancel := context.WithCancel(context.Background())
	pr, pw := io.Pipe()
	dDone := make(chan error, 1)
	go func() {
		defer func() { _ = pw.Close() }()
		dDone <- serveDaemon(dCtx, rt, sock, cfg.DBPath, home, state.IsolationIsolated, true, pw)
	}()
	if _, err := bufio.NewReader(pr).ReadString('\n'); err != nil {
		dCancel()
		t.Fatalf("read ready line: %v", err)
	}

	var out, errBuf bytes.Buffer
	if err := runCLI([]string{
		"run", "--home", home, "--provider", "agy", "--account", "auto-1",
		"--binary", fakeACP, "hello",
	}, &out, &errBuf); err != nil {
		dCancel()
		t.Fatalf("auto-delegated run failed: %v stderr=%q", err, errBuf.String())
	}
	if !strings.Contains(out.String(), "state=completed") || !strings.Contains(out.String(), "via-daemon") {
		dCancel()
		t.Fatalf("unexpected auto-delegated run output: %q", out.String())
	}
	// Verify the daemon's in-process runtime actually owns the session/account.
	accts, err := rt.ListAccounts(context.Background(), account.ProviderAgy)
	if err != nil || len(accts) != 1 || accts[0].AccountID != "auto-1" {
		dCancel()
		t.Fatalf("expected daemon runtime to hold auto-1 account, got (%+v, %v)", accts, err)
	}

	dCancel()
	if err := <-dDone; err != nil {
		t.Fatalf("serveDaemon: %v", err)
	}
}

func TestDaemonSubscribeReceivesExternalWriterActivities(t *testing.T) {
	home := t.TempDir()
	sock := shortDaemonSocket(t)
	dbPath := filepath.Join(home, "runtime.db")

	cfg := runtime.DefaultConfig()
	cfg.HomeDir = home
	cfg.DBPath = dbPath
	rt, err := runtime.Open(context.Background(), cfg)
	if err != nil {
		t.Fatalf("runtime.Open: %v", err)
	}
	defer closeRuntime(context.Background(), rt)

	dCtx, dCancel := context.WithCancel(context.Background())
	pr, pw := io.Pipe()
	dDone := make(chan error, 1)
	go func() {
		defer func() { _ = pw.Close() }()
		dDone <- serveDaemon(dCtx, rt, sock, dbPath, home, state.IsolationIsolated, true, pw)
	}()
	if _, err := bufio.NewReader(pr).ReadString('\n'); err != nil {
		dCancel()
		t.Fatalf("read ready line: %v", err)
	}

	cliCtx, cliCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cliCancel()
	cli, err := ipc.Dial(cliCtx, sock)
	if err != nil {
		dCancel()
		t.Fatalf("ipc.Dial: %v", err)
	}
	defer func() { _ = cli.Close() }()

	sub, err := cli.Subscribe(cliCtx, ipc.SubscribeRequest{AfterSeq: 0})
	if err != nil {
		dCancel()
		t.Fatalf("Subscribe: %v", err)
	}
	defer func() { _ = sub.Close() }()

	// External standalone writer commits directly to runtime.db.
	extStore, err := journal.Open(dbPath, journal.Options{})
	if err != nil {
		dCancel()
		t.Fatalf("external journal.Open: %v", err)
	}
	defer func() { _ = extStore.Close() }()

	for i := 1; i <= 3; i++ {
		if _, err := extStore.CommitActivity(cliCtx, journal.ActivityRecord{
			Level:   journal.LevelL0,
			Kind:    "external.note",
			Payload: json.RawMessage(`{"ext":true}`),
		}, nil); err != nil {
			dCancel()
			t.Fatalf("external CommitActivity %d: %v", i, err)
		}
	}

	var gotSeqs []int64
	for len(gotSeqs) < 3 {
		select {
		case msg, ok := <-sub.Messages():
			if !ok {
				dCancel()
				t.Fatalf("subscription closed early: %v", sub.Err())
			}
			if msg.Event != nil {
				if msg.Event.Kind != "external.note" {
					dCancel()
					t.Fatalf("unexpected event kind %q", msg.Event.Kind)
				}
				gotSeqs = append(gotSeqs, msg.Event.Seq)
			}
		case <-cliCtx.Done():
			dCancel()
			t.Fatalf("timed out waiting for external activities, got %v", gotSeqs)
		}
	}
	for i := 1; i < len(gotSeqs); i++ {
		if gotSeqs[i] <= gotSeqs[i-1] {
			dCancel()
			t.Fatalf("non-monotonic/duplicate seqs: %v", gotSeqs)
		}
	}

	_ = sub.Close()
	_ = cli.Close()
	dCancel()
	if err := <-dDone; err != nil {
		t.Fatalf("serveDaemon: %v", err)
	}
}

func TestPreflightFailuresCreateZeroRuntimeDBAndSymlinkHint(t *testing.T) {
	// 1. sync preflight failure (missing native-dir & symlink native-dir) creates zero runtime.db.
	base := t.TempDir()
	syncHome := filepath.Join(base, "sync-home")
	syncDB := filepath.Join(base, "sync.db")
	var stdout, stderr bytes.Buffer
	err := runCLI([]string{
		"sync", "--provider", "codex", "--account", "acct-1",
		"--native-dir", filepath.Join(base, "does-not-exist"),
		"--home", syncHome, "--db", syncDB,
	}, &stdout, &stderr)
	if !errors.Is(err, ianussync.ErrSourceNotFound) {
		t.Fatalf("sync missing native-dir err = %v, want ErrSourceNotFound", err)
	}
	if _, statErr := os.Stat(syncDB); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("sync preflight failure created DB %s: %v", syncDB, statErr)
	}

	// 2. daemon preflight failures (length, symlink, 0755 dir) create zero runtime.db.
	dHome := filepath.Join(base, "daemon-home")
	dDB := filepath.Join(base, "daemon.db")

	longSock := filepath.Join(base, strings.Repeat("a", 110), "d.sock")
	if err := runCLI([]string{"daemon", "--home", dHome, "--db", dDB, "--socket", longSock}, &stdout, &stderr); err == nil {
		t.Fatal("expected daemon socket length error")
	}
	if _, statErr := os.Stat(dDB); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("daemon length failure created DB: %v", statErr)
	}

	symDir, err := os.MkdirTemp("", "isym-")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(symDir) })
	symSock := filepath.Join(symDir, "sym.sock")
	if err := os.Symlink(filepath.Join(symDir, "target.sock"), symSock); err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	err = runCLI([]string{"daemon", "--home", dHome, "--db", dDB, "--socket", symSock}, &stdout, &stderr)
	if !errors.Is(err, ipc.ErrSymlinkSocket) {
		t.Fatalf("daemon symlink err = %v, want ErrSymlinkSocket", err)
	}
	if _, statErr := os.Stat(dDB); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("daemon symlink failure created DB: %v", statErr)
	}

	looseDir, err := os.MkdirTemp("", "ilse-")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(looseDir) })
	if err := os.Chmod(looseDir, 0o755); err != nil { //nolint:gosec // test loose directory perm
		t.Fatalf("Chmod: %v", err)
	}
	err = runCLI([]string{"daemon", "--home", dHome, "--db", dDB, "--socket", filepath.Join(looseDir, "d.sock")}, &stdout, &stderr)
	if !errors.Is(err, ipc.ErrInvalidSocketPath) {
		t.Fatalf("daemon 0755 dir err = %v, want ErrInvalidSocketPath", err)
	}
	if _, statErr := os.Stat(dDB); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("daemon dir perm failure created DB: %v", statErr)
	}
	if info, sErr := os.Stat(looseDir); sErr != nil || info.Mode().Perm() != 0o755 {
		t.Fatalf("daemon preflight mutated looseDir perm: info=%v err=%v", info, sErr)
	}

	// 3. Symlink socket dial failure must NOT emit self-defeating start-daemon hint.
	for _, cmdArgs := range [][]string{
		{"cancel", "--socket", symSock, "--turn", "t-1"},
		{"run", "--socket", symSock, "hello"},
	} {
		err = runCLI(cmdArgs, &stdout, &stderr)
		if !errors.Is(err, ipc.ErrSymlinkSocket) {
			t.Fatalf("%v err = %v, want ErrSymlinkSocket", cmdArgs, err)
		}
		if strings.Contains(err.Error(), "start 'ianus daemon --socket") {
			t.Fatalf("%v emitted self-defeating daemon hint: %v", cmdArgs, err)
		}
		if !strings.Contains(err.Error(), "non-symlink path") {
			t.Fatalf("%v missing non-symlink path guidance: %v", cmdArgs, err)
		}
	}

	// 4. Root --help describes all subcommands.
	stdout.Reset()
	stderr.Reset()
	if err := runCLI([]string{"--help"}, &stdout, &stderr); err != nil {
		t.Fatalf("--help failed: %v", err)
	}
	helpText := stdout.String()
	for _, cmd := range []string{"run", "ps", "tail", "cancel", "replay", "doctor", "account", "probe", "sync", "daemon", "journal", "version"} {
		if !strings.Contains(helpText, "  "+cmd+" ") {
			t.Fatalf("root --help missing description line for %q:\n%s", cmd, helpText)
		}
	}
}

func TestRunRelativeCWDAndDaemonRejectsRelative(t *testing.T) {
	home := t.TempDir()
	clientDir := t.TempDir()
	cwdOut := filepath.Join(t.TempDir(), "captured.cwd")
	sock := shortDaemonSocket(t)

	fakeACP := filepath.Join(t.TempDir(), "fake-acp-pwd.sh")
	script := `#!/bin/sh
n=0
sid=""
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([^,}]*\).*/\1/p')
      printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentInfo":{"name":"fake-pwd","version":"1"},"agentCapabilities":{}}}\n' "$id"
      ;;
    *'"method":"session/new"'*)
      n=$((n + 1))
      sid="s-$$-$n"
      pwd > "` + cwdOut + `"
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([^,}]*\).*/\1/p')
      printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"%s"}}\n' "$id" "$sid"
      ;;
    *'"method":"session/prompt"'*)
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([^,}]*\).*/\1/p')
      printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn"}}\n' "$id"
      ;;
    *'"method":"session/close"'*)
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([^,}]*\).*/\1/p')
      printf '{"jsonrpc":"2.0","id":%s,"result":{}}\n' "$id"
      ;;
  esac
done
`
	if err := os.WriteFile(fakeACP, []byte(script), 0o700); err != nil { //nolint:gosec // executable test script
		t.Fatalf("write fake-acp-pwd: %v", err)
	}

	cfg := runtime.DefaultConfig()
	cfg.HomeDir = home
	cfg.DBPath = filepath.Join(home, "runtime.db")
	rt, err := runtime.Open(context.Background(), cfg)
	if err != nil {
		t.Fatalf("runtime.Open: %v", err)
	}
	defer closeRuntime(context.Background(), rt)

	dCtx, dCancel := context.WithCancel(context.Background())
	pr, pw := io.Pipe()
	dDone := make(chan error, 1)
	go func() {
		defer func() { _ = pw.Close() }()
		dDone <- serveDaemon(dCtx, rt, sock, cfg.DBPath, home, state.IsolationIsolated, true, pw)
	}()
	if _, err := bufio.NewReader(pr).ReadString('\n'); err != nil {
		dCancel()
		t.Fatalf("read daemon ready line: %v", err)
	}

	// (a) Relative --cwd . from client resolves to client's absolute dir before IPC.
	t.Chdir(clientDir)
	var out, errBuf bytes.Buffer
	if err := runCLI([]string{
		"run", "--socket", sock, "--home", home,
		"--provider", "agy", "--account", "cwd-acct",
		"--cwd", ".", "--binary", fakeACP, "hello",
	}, &out, &errBuf); err != nil {
		dCancel()
		t.Fatalf("run --cwd . failed: %v stderr=%q", err, errBuf.String())
	}
	gotRaw, err := os.ReadFile(cwdOut) //nolint:gosec // test temp file
	if err != nil {
		dCancel()
		t.Fatalf("read captured cwd: %v", err)
	}
	gotCWD, err := filepath.EvalSymlinks(strings.TrimSpace(string(gotRaw)))
	if err != nil {
		dCancel()
		t.Fatalf("EvalSymlinks gotCWD: %v", err)
	}
	wantCWD, err := filepath.EvalSymlinks(clientDir)
	if err != nil {
		dCancel()
		t.Fatalf("EvalSymlinks clientDir: %v", err)
	}
	if gotCWD != wantCWD {
		dCancel()
		t.Fatalf("captured cwd = %q, want client abs dir %q", gotCWD, wantCWD)
	}

	// (b) Direct IPC RunTurn with relative cwd "sub" fails closed with ErrInvalidParams.
	cli, err := ipc.Dial(context.Background(), sock)
	if err != nil {
		dCancel()
		t.Fatalf("ipc.Dial: %v", err)
	}
	defer func() { _ = cli.Close() }()
	_, err = cli.RunTurn(context.Background(), ipc.RunTurnRequest{
		Provider: "agy",
		CWD:      "sub",
		Prompt:   "hello",
	})
	var rpcErr *ipc.RPCError
	if !errors.As(err, &rpcErr) || !strings.Contains(rpcErr.Message, ipc.ErrInvalidParams.Error()) || !strings.Contains(rpcErr.Message, "cwd must be absolute") {
		dCancel()
		t.Fatalf("direct IPC relative cwd err = %v, want %q and 'cwd must be absolute'", err, ipc.ErrInvalidParams.Error())
	}
	h := &runtimeIPCHandler{rt: rt, defaultMode: state.IsolationIsolated}
	if _, err := h.RunTurn(context.Background(), ipc.RunTurnRequest{Provider: "agy", CWD: "sub", Prompt: "hello"}); !errors.Is(err, ipc.ErrInvalidParams) {
		dCancel()
		t.Fatalf("handler relative cwd err = %v, want ErrInvalidParams", err)
	}

	_ = cli.Close()
	dCancel()
	if err := <-dDone; err != nil {
		t.Fatalf("serveDaemon: %v", err)
	}
}

func TestSubscribeLoopHoldsCursorOnPollError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	bus := activity.NewBus(activity.BusConfig{})
	defer bus.Close()
	filter := activity.FilterAll()
	sub := bus.Subscribe(filter, 16)
	bus.Publish(activity.Envelope{Seq: 102, Kind: "note", Redacted: true})

	var calls atomic.Int32
	var gotAfter [2]atomic.Int64
	fakeSubFrom := func(_ context.Context, afterSeq int64, _ activity.Filter) ([]activity.Envelope, *activity.Subscription, error) {
		n := calls.Add(1)
		if n <= 2 {
			gotAfter[n-1].Store(afterSeq)
		}
		if n == 1 {
			return nil, nil, errors.New("transient poll error")
		}
		if n == 2 {
			return []activity.Envelope{
				{Seq: 101, Kind: "note", Redacted: true},
				{Seq: 102, Kind: "note", Redacted: true},
			}, nil, nil
		}
		return nil, nil, nil
	}

	out := make(chan ipc.Event, 8)
	done := make(chan struct{})
	go func() {
		defer close(done)
		subscribeLoop(ctx, 100, filter, nil, sub, fakeSubFrom, 25*time.Millisecond, out)
	}()

	var gotSeqs []int64
	timeout := time.After(2 * time.Second)
	for len(gotSeqs) < 2 {
		select {
		case ev, ok := <-out:
			if !ok {
				t.Fatalf("out closed early after %v", gotSeqs)
			}
			gotSeqs = append(gotSeqs, ev.Seq)
		case <-timeout:
			t.Fatalf("timed out waiting for seqs 101,102; got %v (calls=%d)", gotSeqs, calls.Load())
		}
	}
	cancel()
	<-done

	if len(gotSeqs) != 2 || gotSeqs[0] != 101 || gotSeqs[1] != 102 {
		t.Fatalf("got seqs %v, want [101 102]", gotSeqs)
	}
	if calls.Load() < 2 {
		t.Fatalf("expected >= 2 poll calls, got %d", calls.Load())
	}
	if gotAfter[0].Load() != 100 || gotAfter[1].Load() != 100 {
		t.Fatalf("poll cursor advanced on error: afterSeq=[%d %d], want [100 100]", gotAfter[0].Load(), gotAfter[1].Load())
	}
	for ev := range out {
		t.Fatalf("unexpected extra event after cancel: %+v", ev)
	}
}

func TestWindowsDaemonPipeResolution(t *testing.T) {
	home := `C:\Users\alice\.codices`
	def := defaultDaemonSocketForOS("windows", home)
	if !strings.HasPrefix(def, `\\.\pipe\ianus-`) || len(def) != len(`\\.\pipe\ianus-`)+8 {
		t.Fatalf("defaultDaemonSocketForOS(windows) = %q, want \\\\.\\pipe\\ianus-<8hex>", def)
	}
	if got, err := resolveDaemonSocketForOS("windows", "", home); err != nil || got != def {
		t.Fatalf("resolveDaemonSocketForOS(windows, empty) = (%q, %v), want %q", got, err, def)
	}
	custom := `\\.\pipe\MyCustomIanusPipe`
	if got, err := resolveDaemonSocketForOS("windows", custom, home); err != nil || got != custom {
		t.Fatalf("resolveDaemonSocketForOS(windows, custom) = (%q, %v), want verbatim %q", got, err, custom)
	}
	// Long pipe path must not be mangled by filepath.Abs.
	longPipe := `\\.\pipe\` + strings.Repeat("p", 120)
	if got, err := resolveDaemonSocketForOS("windows", longPipe, home); err != nil || got != longPipe {
		t.Fatalf("resolveDaemonSocketForOS(windows, longPipe) = (%q, %v), want verbatim", got, err)
	}
}
