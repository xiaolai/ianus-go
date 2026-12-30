package conformance_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/approval"
	"github.com/xiaolai/ianus-go/pkg/journal"
	"github.com/xiaolai/ianus-go/pkg/runtime"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func TestMidTurnCrashNoAutoReplay(t *testing.T) {
	ctx := context.Background()
	home := t.TempDir()
	countFile := filepath.Join(home, "prompt_count")
	rt := openTestRuntime(t, home, account.ProviderAgy, makeWrapper(t, "crash-mid-turn", envCountFile+"="+countFile), 0)
	defer func() { _ = rt.Close(ctx) }()

	acct, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{RegisterRequest: account.RegisterRequest{AccountID: "a1", Provider: account.ProviderAgy, Mode: state.IsolationIsolated, AuthState: state.AuthLoggedIn}})
	if err != nil {
		t.Fatalf("RegisterAccount: %v", err)
	}
	sess, err := rt.OpenSession(ctx, runtime.OpenSessionRequest{AccountID: acct.AccountID, CWD: home})
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}
	res, _ := rt.RunTurn(ctx, runtime.RunTurnRequest{TurnID: "crash-t1", SessionID: sess.SessionID, Prompt: "boom"})
	if !res.State.IsTerminal() {
		t.Fatalf("expected terminal state after crash, got %d", res.State)
	}
	data, err := os.ReadFile(countFile) //nolint:gosec // temp file created in test
	if err != nil || string(data) != "1" {
		t.Fatalf("expected exactly 1 prompt (no auto-replay), got %q, %v", data, err)
	}
}

func TestOversizedFrameRecovery(t *testing.T) {
	ctx := context.Background()
	home := t.TempDir()
	rt := openTestRuntime(t, home, account.ProviderAgy, makeWrapper(t, "oversized"), 4096)
	defer func() { _ = rt.Close(ctx) }()

	acct, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{RegisterRequest: account.RegisterRequest{AccountID: "a2", Provider: account.ProviderAgy, Mode: state.IsolationIsolated, AuthState: state.AuthLoggedIn}})
	if err != nil {
		t.Fatalf("RegisterAccount: %v", err)
	}
	sess, err := rt.OpenSession(ctx, runtime.OpenSessionRequest{AccountID: acct.AccountID, CWD: home})
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}
	res, err := rt.RunTurn(ctx, runtime.RunTurnRequest{TurnID: "big-t1", SessionID: sess.SessionID, Prompt: "go"})
	if err != nil || res.State != state.TurnCompleted {
		t.Fatalf("expected recovery & TurnCompleted, got %+v, %v", res, err)
	}
	hist, sub, err := rt.SubscribeFrom(ctx, 0, activity.FilterAll())
	if err != nil {
		t.Fatalf("SubscribeFrom: %v", err)
	}
	defer sub.Close()
	sawRecovered := false
	for _, env := range hist {
		if env.Kind == activity.KindMessageDelta && strings.Contains(string(env.Payload), "recovered") {
			sawRecovered = true
		}
	}
	if !sawRecovered {
		t.Fatal("expected recovered message delta after oversized frame")
	}
}

func TestApprovalCancelAndFailServerRace(t *testing.T) {
	router := approval.NewRouter(nil)
	owner := approval.CallerOwner{SessionID: "s1", TurnID: "t1", AccountID: "a1", Generation: 1, Principal: "p1"}
	ch1, err := router.Register(approval.PendingRequest{ApprovalID: "apr-1", ServerID: "srv-1", Kind: "command_exec"}, owner)
	if err != nil {
		t.Fatalf("Register 1: %v", err)
	}
	ch2, err := router.Register(approval.PendingRequest{ApprovalID: "apr-2", ServerID: "srv-1", Kind: "file_change"}, owner)
	if err != nil {
		t.Fatalf("Register 2: %v", err)
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); router.FailServer("srv-1", errors.New("eof")) }()
	go func() { defer wg.Done(); router.FailTurn("t1", errors.New("cancel")) }()
	wg.Wait()

	for i, ch := range []<-chan approval.Result{ch1, ch2} {
		select {
		case res := <-ch:
			if !errors.Is(res.Err, approval.ErrServerLost) && !errors.Is(res.Err, approval.ErrTurnCancelled) {
				t.Fatalf("ch%d unexpected err: %v", i+1, res.Err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("ch%d hung", i+1)
		}
	}
}

func TestSlowConsumerLagAndGapFreeCatchUp(t *testing.T) {
	bus := activity.NewBus(activity.BusConfig{BufferSize: 1})
	defer bus.Close()

	slow := bus.Subscribe(activity.FilterAll(), 1)
	defer slow.Close()

	for i := int64(1); i <= 25; i++ {
		bus.Publish(activity.Envelope{Seq: i, TS: time.Now().UTC(), Level: activity.LevelL1, Kind: activity.KindMessageDelta})
	}
	if slow.Dropped() == 0 {
		t.Fatal("expected slow subscriber to drop events")
	}
	<-slow.Events() // drain first buffered item
	// Trigger lag marker emission on next publish.
	bus.Publish(activity.Envelope{Seq: 26, TS: time.Now().UTC(), Level: activity.LevelL1, Kind: activity.KindMessageDelta})
	ev := <-slow.Events()
	if ev.Kind != activity.KindSubscriberLagged {
		t.Fatalf("expected KindSubscriberLagged, got %s", ev.Kind)
	}

	// Verify gap-free SQLite catch-up through Runtime.SubscribeFrom.
	ctx := context.Background()
	home := t.TempDir()
	rt := openTestRuntime(t, home, account.ProviderAgy, makeWrapper(t, "unknown-field"), 0)
	defer func() { _ = rt.Close(ctx) }()
	acct, _ := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{RegisterRequest: account.RegisterRequest{AccountID: "a-lag", Provider: account.ProviderAgy, Mode: state.IsolationIsolated, AuthState: state.AuthLoggedIn}})
	sess, _ := rt.OpenSession(ctx, runtime.OpenSessionRequest{AccountID: acct.AccountID, CWD: home})
	_, _ = rt.RunTurn(ctx, runtime.RunTurnRequest{TurnID: "lag-t1", SessionID: sess.SessionID, Prompt: "hi"})

	hist, sub, err := rt.SubscribeFrom(ctx, 1, activity.FilterAll())
	if err != nil {
		t.Fatalf("SubscribeFrom: %v", err)
	}
	defer sub.Close()
	if len(hist) == 0 || hist[0].Seq != 2 {
		t.Fatalf("expected catch-up starting at seq 2, got len=%d first=%+v", len(hist), hist)
	}
	for i := 1; i < len(hist); i++ {
		if hist[i].Seq != hist[i-1].Seq+1 {
			t.Fatalf("gap between %d and %d", hist[i-1].Seq, hist[i].Seq)
		}
	}
}

func TestSIGTERMGrandchildKillTree(t *testing.T) {
	ctx := context.Background()
	home := t.TempDir()
	pidFile := filepath.Join(home, "grandchild.pid")
	rt := openTestRuntime(t, home, account.ProviderAgy, makeWrapper(t, "ignore-sigterm", envChildPIDFile+"="+pidFile), 0)

	acct, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{RegisterRequest: account.RegisterRequest{AccountID: "a-sig", Provider: account.ProviderAgy, Mode: state.IsolationIsolated, AuthState: state.AuthLoggedIn}})
	if err != nil {
		t.Fatalf("RegisterAccount: %v", err)
	}
	if _, err := rt.StartServer(ctx, acct.AccountID, runtime.ServerOptions{CWD: home}); err != nil {
		t.Fatalf("StartServer: %v", err)
	}
	var gcPID int
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if b, rErr := os.ReadFile(pidFile); rErr == nil { //nolint:gosec // temp file created in test
			gcPID, _ = strconv.Atoi(strings.TrimSpace(string(b)))
			if gcPID > 0 {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if gcPID <= 0 {
		t.Fatal("grandchild pid not recorded")
	}
	if err := rt.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Poll briefly for kernel teardown; ESRCH proves grandchild is dead.
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if err := syscall.Kill(gcPID, 0); errors.Is(err, syscall.ESRCH) {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("grandchild PID %d survived -pgid teardown", gcPID)
}

func TestUnknownFieldPreservedInL2Raw(t *testing.T) {
	ctx := context.Background()
	home := t.TempDir()
	rt := openTestRuntime(t, home, account.ProviderAgy, makeWrapper(t, "unknown-field"), 0)
	defer func() { _ = rt.Close(ctx) }()

	acct, _ := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{RegisterRequest: account.RegisterRequest{AccountID: "a-unk", Provider: account.ProviderAgy, Mode: state.IsolationIsolated, AuthState: state.AuthLoggedIn}})
	sess, _ := rt.OpenSession(ctx, runtime.OpenSessionRequest{AccountID: acct.AccountID, CWD: home})
	res, err := rt.RunTurn(ctx, runtime.RunTurnRequest{TurnID: "unk-t1", SessionID: sess.SessionID, Prompt: "hi"})
	if err != nil || res.State != state.TurnCompleted {
		t.Fatalf("RunTurn = %+v, %v", res, err)
	}
	hist, sub, err := rt.SubscribeFrom(ctx, 0, activity.FilterAll())
	if err != nil {
		t.Fatalf("SubscribeFrom: %v", err)
	}
	defer sub.Close()
	for _, env := range hist {
		if env.Level == activity.LevelL2 && strings.Contains(string(env.Raw), `"futureField":{"x":42}`) {
			return
		}
	}
	t.Fatal("expected unknown field preserved verbatim in L2 Raw")
}

func TestCrashRestartReconcileStartup(t *testing.T) {
	ctx := context.Background()
	home := t.TempDir()
	st, err := journal.Open(filepath.Join(home, "runtime.db"), journal.Options{})
	if err != nil {
		t.Fatalf("journal.Open: %v", err)
	}
	_, _ = st.RegisterAccountTx(ctx, journal.AccountRecord{AccountID: "a-r", Provider: "agy", IsolationMode: journal.IsolationIsolated, ProfileDir: filepath.Join(home, "engines", "agy", "a-r"), AuthState: journal.AuthLoggedIn}, nil)
	_, _ = st.UpsertServer(ctx, journal.ServerRecord{ServerID: "srv-r", Dialect: "acp-v1", Provider: "agy", AccountID: "a-r", IsolationScope: "isolated:a-r", State: journal.ServerReady, PID: 999998, PGID: 999998, OSStartTime: 1})
	_, _ = st.CreateSession(ctx, journal.SessionRecord{SessionID: "sess-r", ServerID: "srv-r", AccountID: "a-r", Provider: "agy", Dialect: "acp-v1", AccountGeneration: 1, IsolationMode: journal.IsolationIsolated, CWD: home, State: journal.SessionActive})
	var d [32]byte
	_, _ = st.CreateTurn(ctx, journal.TurnRecord{TurnID: "turn-r", SessionID: "sess-r", ServerID: "srv-r", AccountID: "a-r", AccountGeneration: 1, Principal: "p", RequestID: "rq", RequestDigest: d, State: journal.TurnRunning})
	_, _ = st.AcquireLease(ctx, journal.LeaseRecord{LeaseID: "lease-r", ServerID: "srv-r", TurnID: "turn-r", PID: 999998, PGID: 999998, OSStartTime: 1, LockKey: "server:r", Status: journal.LeaseStatusActive})
	_ = st.Close()

	cfg := runtime.DefaultConfig()
	cfg.HomeDir = home
	rt, err := runtime.Open(ctx, cfg)
	if err != nil {
		t.Fatalf("runtime.Open: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()
	if rep := rt.StartupReport(); rep.LostTurns != 1 || rep.LostLeases != 1 {
		t.Fatalf("unexpected reconcile report: %+v", rep)
	}
}

func TestSecretCanaryZeroLeak(t *testing.T) {
	ctx := context.Background()
	home := t.TempDir()
	rt := openTestRuntime(t, home, account.ProviderClaude, makeWrapper(t, "claude-canary"), 0)

	sub := rt.Subscribe(activity.FilterAll())
	defer sub.Close()

	acct, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{AccountID: "c-canary", Provider: account.ProviderClaude, Mode: state.IsolationIsolated, AuthState: state.AuthLoggedIn},
		BackendEnv:      &account.BackendEnv{Ref: "canary-ref", BaseURL: "http://127.0.0.1:9", AuthToken: envCanaryLiteral, Model: "claude-sonnet-4-20250514"},
	})
	if err != nil {
		t.Fatalf("RegisterAccount: %v", err)
	}
	sess, err := rt.OpenSession(ctx, runtime.OpenSessionRequest{AccountID: acct.AccountID, CWD: home})
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}
	if _, err := rt.RunTurn(ctx, runtime.RunTurnRequest{TurnID: "canary-t1", SessionID: sess.SessionID, Prompt: "leak " + envCanaryLiteral}); err != nil {
		t.Fatalf("RunTurn: %v", err)
	}
	hist, rSub, err := rt.SubscribeFrom(ctx, 0, activity.FilterAll())
	if err != nil {
		t.Fatalf("SubscribeFrom: %v", err)
	}
	rSub.Close()
	for _, env := range hist {
		b, _ := json.Marshal(env)
		if strings.Contains(string(b), envCanaryLiteral) {
			t.Fatalf("canary leaked in journal envelope seq=%d: %s", env.Seq, b)
		}
	}
	if err := rt.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	for _, name := range []string{"runtime.db", "runtime.db-wal", "runtime.db-shm"} {
		p := filepath.Join(home, name)
		raw, rErr := os.ReadFile(p) //nolint:gosec // temp DB file created in test
		if rErr != nil {
			continue
		}
		if bytes.Contains(raw, []byte(envCanaryLiteral)) {
			t.Fatalf("canary leaked in on-disk SQLite file %s", name)
		}
	}
drain:
	for {
		select {
		case env, ok := <-sub.Events():
			if !ok {
				break drain
			}
			b, _ := json.Marshal(env)
			if strings.Contains(string(b), envCanaryLiteral) {
				t.Fatalf("canary leaked on live Bus: %s", b)
			}
		default:
			break drain
		}
	}
}

func TestNativeProfileZeroMutation(t *testing.T) {
	ctx := context.Background()
	home := t.TempDir()
	nativeDir := filepath.Join(t.TempDir(), "mock-native-codex")
	if err := os.MkdirAll(nativeDir, 0o700); err != nil {
		t.Fatalf("mkdir native: %v", err)
	}
	sentinel := filepath.Join(nativeDir, "auth.json")
	orig := []byte(`{"sentinel":"untouched"}`)
	if err := os.WriteFile(sentinel, orig, 0o644); err != nil { //nolint:gosec // verifies native file mode stays untouched
		t.Fatalf("write sentinel: %v", err)
	}
	past := time.Unix(1700000000, 0)
	_ = os.Chtimes(sentinel, past, past)
	beforeInfo, err := os.Stat(sentinel)
	if err != nil {
		t.Fatalf("stat before: %v", err)
	}

	cfg := runtime.DefaultConfig()
	cfg.HomeDir = home
	cfg.GOOS = "darwin"
	rt, err := runtime.Open(ctx, cfg)
	if err != nil {
		t.Fatalf("runtime.Open: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	if _, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{AccountID: "native-codex", Provider: account.ProviderCodex, Mode: state.IsolationNative, ProfileDir: nativeDir, AuthState: state.AuthLoggedIn},
	}); err != nil {
		t.Fatalf("RegisterAccount native: %v", err)
	}
	if _, err := rt.Doctor(ctx); err != nil {
		t.Fatalf("Doctor: %v", err)
	}
	afterInfo, err := os.Stat(sentinel)
	if err != nil {
		t.Fatalf("stat after: %v", err)
	}
	afterBytes, _ := os.ReadFile(sentinel) //nolint:gosec // temp file created in test
	if !bytes.Equal(afterBytes, orig) || afterInfo.Mode() != beforeInfo.Mode() || !afterInfo.ModTime().Equal(beforeInfo.ModTime()) {
		t.Fatalf("native profile mutated: before=%v/%v after=%v/%v", beforeInfo.Mode(), beforeInfo.ModTime(), afterInfo.Mode(), afterInfo.ModTime())
	}
	entries, _ := os.ReadDir(nativeDir)
	if len(entries) != 1 {
		t.Fatalf("expected zero extra files in native dir, got %d", len(entries))
	}
}
