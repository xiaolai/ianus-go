package conformance_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/proc"
	"github.com/xiaolai/ianus-go/pkg/rpc"
	"github.com/xiaolai/ianus-go/pkg/runtime"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func TestFourProviderBurstAndConcurrentReplaySoak(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	home := t.TempDir()
	acpWrap := makeWrapper(t, "acp-burst")
	cfg := runtime.DefaultConfig()
	cfg.HomeDir = home
	cfg.GOOS = "darwin"
	cfg.KillGrace = 250 * time.Millisecond
	cfg.BusBufferSize = 4096
	cfg.BinaryOverrides = map[account.Provider]string{
		account.ProviderCodex:  makeWrapper(t, "codex-burst"),
		account.ProviderAgy:    acpWrap,
		account.ProviderGrok:   acpWrap,
		account.ProviderClaude: makeWrapper(t, "claude-burst"),
	}
	rt, err := runtime.Open(ctx, cfg)
	if err != nil {
		t.Fatalf("runtime.Open: %v", err)
	}
	defer func() { _ = rt.Close(context.Background()) }()

	providers := []account.Provider{
		account.ProviderCodex, account.ProviderAgy, account.ProviderGrok, account.ProviderClaude,
	}
	sessions := make([]runtime.Session, 0, len(providers))
	for _, p := range providers {
		acctID := "soak-" + string(p)
		req := runtime.RegisterAccountRequest{
			RegisterRequest: account.RegisterRequest{
				AccountID: acctID, Provider: p, Mode: state.IsolationIsolated, AuthState: state.AuthLoggedIn,
			},
		}
		if p == account.ProviderClaude {
			req.BackendEnv = &account.BackendEnv{Ref: "soak", BaseURL: "http://127.0.0.1:9", AuthToken: "soak-token", Model: "claude-sonnet-4-20250514"}
		}
		if _, err := rt.RegisterAccount(ctx, req); err != nil {
			t.Fatalf("RegisterAccount(%s): %v", p, err)
		}
		sess, err := rt.OpenSession(ctx, runtime.OpenSessionRequest{AccountID: acctID, CWD: home})
		if err != nil {
			t.Fatalf("OpenSession(%s): %v", p, err)
		}
		sessions = append(sessions, sess)
	}

	// Launch 4 concurrent burst turns + 6 concurrent SubscribeFrom(0) replay readers.
	doneTurns := make(chan struct{})
	errCh := make(chan error, 16)
	var turnWG sync.WaitGroup
	for _, sess := range sessions {
		turnWG.Add(1)
		go func(s runtime.Session) {
			defer turnWG.Done()
			res, tErr := rt.RunTurn(ctx, runtime.RunTurnRequest{
				TurnID: "soak-turn-" + string(s.Provider), SessionID: s.SessionID, Prompt: "burst",
			})
			if tErr != nil || res.State != state.TurnCompleted {
				errCh <- fmt.Errorf("%s turn failed: state=%s err=%v", s.Provider, res.State.String(), tErr)
				return
			}
			if errors.Is(tErr, rpc.ErrInboundQueueFull) {
				errCh <- fmt.Errorf("%s hit ErrInboundQueueFull", s.Provider)
			}
		}(sess)
	}
	go func() {
		turnWG.Wait()
		close(doneTurns)
	}()

	var readWG sync.WaitGroup
	for i := range 6 {
		readWG.Add(1)
		go func(idx int) {
			defer readWG.Done()
			hist, sub, sErr := rt.SubscribeFrom(ctx, 0, activity.FilterAll())
			if sErr != nil {
				errCh <- fmt.Errorf("reader[%d] SubscribeFrom: %w", idx, sErr)
				return
			}
			var live []activity.Envelope
			for draining := true; draining; {
				select {
				case env, ok := <-sub.Events():
					if !ok {
						draining = false
					} else {
						live = append(live, env)
					}
				case <-doneTurns:
					for {
						select {
						case env, ok := <-sub.Events():
							if !ok {
								draining = false
								break
							}
							live = append(live, env)
						default:
							draining = false
						}
						if !draining {
							break
						}
					}
				}
			}
			dropped := sub.Dropped()
			sub.Close()
			if dropped != 0 {
				errCh <- fmt.Errorf("reader[%d] dropped %d events", idx, dropped)
				return
			}
			var lastHist int64
			if len(hist) > 0 {
				lastHist = hist[len(hist)-1].Seq
			}
			if len(live) > 0 && live[0].Seq <= lastHist {
				errCh <- fmt.Errorf("reader[%d] seam duplicate: lastHist=%d firstLive=%d", idx, lastHist, live[0].Seq)
				return
			}
			stitched := append(hist, live...)
			for j := 1; j < len(stitched); j++ {
				if stitched[j].Seq != stitched[j-1].Seq+1 {
					errCh <- fmt.Errorf("reader[%d] gap/dup between %d and %d", idx, stitched[j-1].Seq, stitched[j].Seq)
					return
				}
			}
		}(i)
		time.Sleep(time.Millisecond)
	}
	<-doneTurns
	readWG.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatal(e)
	}

	// Verify zero ErrInboundQueueFull diagnostics were emitted into the journal.
	hist, sub, err := rt.SubscribeFrom(ctx, 0, activity.FilterAll())
	if err != nil {
		t.Fatalf("final SubscribeFrom: %v", err)
	}
	sub.Close()
	if len(hist) < 600 {
		t.Fatalf("expected >= 600 journal envelopes across 4 providers, got %d", len(hist))
	}
	for _, env := range hist {
		if strings.Contains(string(env.Payload), rpc.ErrInboundQueueFull.Error()) {
			t.Fatalf("saw ErrInboundQueueFull in activity seq=%d: %s", env.Seq, env.Payload)
		}
	}
}

func TestCrashLoopStopServerLogoutAndCloseSessionRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	home := t.TempDir()
	crashFlag := filepath.Join(home, "crash_now")
	if err := os.WriteFile(crashFlag, []byte("1"), 0o600); err != nil { //nolint:gosec // temp file in test dir
		t.Fatalf("write crash flag: %v", err)
	}
	wrapper := makeWrapper(t, "crash-toggle", envCrashFile+"="+crashFlag)

	cfg := runtime.DefaultConfig()
	cfg.HomeDir = home
	cfg.GOOS = "darwin"
	cfg.KillGrace = 250 * time.Millisecond
	cfg.Backoff = state.BackoffPolicy{Base: 5 * time.Millisecond, Max: 10 * time.Millisecond, MaxAttempts: 1}
	cfg.BinaryOverrides = map[account.Provider]string{account.ProviderAgy: wrapper}
	rt, err := runtime.Open(ctx, cfg)
	if err != nil {
		t.Fatalf("runtime.Open: %v", err)
	}
	defer func() { _ = rt.Close(context.Background()) }()

	acct, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{AccountID: "rec-1", Provider: account.ProviderAgy, Mode: state.IsolationIsolated, AuthState: state.AuthLoggedIn},
	})
	if err != nil {
		t.Fatalf("RegisterAccount: %v", err)
	}

	// Exhaust crash-loop backoff -> ErrServerStopped.
	var lastErr error
	for range 4 {
		_, lastErr = rt.StartServer(ctx, acct.AccountID, runtime.ServerOptions{CWD: home})
		if errors.Is(lastErr, proc.ErrServerStopped) {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !errors.Is(lastErr, proc.ErrServerStopped) {
		t.Fatalf("expected proc.ErrServerStopped after crash loop, got %v", lastErr)
	}

	// Find the stopped serverID from KindServerState events.
	hist, sub, err := rt.SubscribeFrom(ctx, 0, activity.Filter{AccountID: acct.AccountID, MaxLevel: activity.LevelL0, Kinds: []activity.Kind{activity.KindServerState}})
	if err != nil {
		t.Fatalf("SubscribeFrom: %v", err)
	}
	sub.Close()
	var stoppedID string
	for _, env := range hist {
		var p struct {
			State state.ServerState `json:"state"`
		}
		if json.Unmarshal(env.Payload, &p) == nil && p.State == state.ServerStopped {
			stoppedID = env.ServerID
		}
	}
	if stoppedID == "" {
		t.Fatal("did not record ServerStopped serverID in journal")
	}

	if err := rt.StopServer(ctx, stoppedID); err != nil {
		t.Fatalf("StopServer(%s) failed to clear exhausted entry: %v", stoppedID, err)
	}
	if err := os.Remove(crashFlag); err != nil {
		t.Fatalf("remove crash flag: %v", err)
	}

	// Fresh StartServer succeeds after clearing exhausted state.
	srv, err := rt.StartServer(ctx, acct.AccountID, runtime.ServerOptions{CWD: home})
	if err != nil {
		t.Fatalf("fresh StartServer after StopServer: %v", err)
	}
	sess, err := rt.OpenSession(ctx, runtime.OpenSessionRequest{ServerID: srv.ServerID, CWD: home})
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}
	res, err := rt.RunTurn(ctx, runtime.RunTurnRequest{SessionID: sess.SessionID, Prompt: "hi"})
	if err != nil || res.State != state.TurnCompleted || res.Result.Summary != "healthy-after-clear" {
		t.Fatalf("RunTurn after recovery = %+v, err=%v", res, err)
	}

	// LogoutAccount stops live servers & bumps generation.
	loggedOut, _, err := rt.LogoutAccount(ctx, acct.AccountID)
	if err != nil || loggedOut.AuthState != state.AuthLoggedOut || loggedOut.Generation <= acct.Generation {
		t.Fatalf("LogoutAccount = %+v, err=%v", loggedOut, err)
	}
	if len(rt.ListServers()) != 0 {
		t.Fatalf("expected 0 live servers after LogoutAccount, got %+v", rt.ListServers())
	}
	if err := rt.CloseSession(ctx, sess.SessionID); err != nil {
		t.Fatalf("CloseSession after logout: %v", err)
	}

	// QuarantineAccount stops live servers & bumps generation.
	acct2, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{AccountID: "rec-2", Provider: account.ProviderAgy, Mode: state.IsolationIsolated, AuthState: state.AuthLoggedIn},
	})
	if err != nil {
		t.Fatalf("RegisterAccount rec-2: %v", err)
	}
	sess2, err := rt.OpenSession(ctx, runtime.OpenSessionRequest{AccountID: acct2.AccountID, CWD: home})
	if err != nil {
		t.Fatalf("OpenSession rec-2: %v", err)
	}
	if err := rt.CloseSession(ctx, sess2.SessionID); err != nil {
		t.Fatalf("CloseSession live: %v", err)
	}
	quar, _, err := rt.QuarantineAccount(ctx, acct2.AccountID, "audit test")
	if err != nil || !quar.Quarantined || quar.Generation <= acct2.Generation {
		t.Fatalf("QuarantineAccount = %+v, err=%v", quar, err)
	}

	doc, err := rt.Doctor(ctx)
	if err != nil {
		t.Fatalf("Doctor: %v", err)
	}
	if len(doc.ActiveServers) != 0 || len(doc.ActiveLeases) != 0 || doc.ActiveLeases == nil {
		t.Fatalf("expected 0 active servers and non-nil empty leases, got servers=%d leases=%#v", len(doc.ActiveServers), doc.ActiveLeases)
	}
}

func TestNativeModeScrubsConflictingParentEnv(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	poisoned := []string{
		"ANTHROPIC_API_KEY", "OPENAI_API_KEY", "CODEX_HOME",
		"CLAUDE_CONFIG_DIR", "GROK_HOME", "CLAUDECODE",
	}
	for _, k := range poisoned {
		t.Setenv(k, "poison-"+k)
	}
	wantHome := t.TempDir()
	t.Setenv("HOME", wantHome)
	t.Setenv("USER", "ianus-test-user")

	home := t.TempDir()
	rt := openTestRuntime(t, home, account.ProviderAgy, makeWrapper(t, "dump-env"), 0)
	defer func() { _ = rt.Close(context.Background()) }()

	acct, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "native-env-scrub", Provider: account.ProviderAgy, Mode: state.IsolationNative, AuthState: state.AuthLoggedIn,
		},
	})
	if err != nil {
		t.Fatalf("RegisterAccount native: %v", err)
	}
	if _, err := rt.OpenSession(ctx, runtime.OpenSessionRequest{AccountID: acct.AccountID, CWD: home, Env: map[string]string{"X": "1"}}); !errors.Is(err, dialect.ErrUnsupported) {
		t.Fatalf("expected dialect.ErrUnsupported for OpenSession env override, got %v", err)
	}
	sess, err := rt.OpenSession(ctx, runtime.OpenSessionRequest{AccountID: acct.AccountID, CWD: home})
	if err != nil {
		t.Fatalf("OpenSession native: %v", err)
	}
	res, err := rt.RunTurn(ctx, runtime.RunTurnRequest{SessionID: sess.SessionID, Prompt: "env"})
	if err != nil || res.State != state.TurnCompleted {
		t.Fatalf("RunTurn native = %+v, err=%v", res, err)
	}

	var got map[string]string
	if err := json.Unmarshal([]byte(res.Result.Summary), &got); err != nil {
		t.Fatalf("unmarshal env summary %q: %v", res.Result.Summary, err)
	}
	for _, k := range poisoned {
		if _, leaked := got[k]; leaked {
			t.Fatalf("poisoned native env var %s leaked to child: %q", k, got[k])
		}
	}
	if got["HOME"] != wantHome || got["USER"] != "ianus-test-user" || got["PATH"] == "" {
		t.Fatalf("essential host env lost: HOME=%q USER=%q PATH_len=%d", got["HOME"], got["USER"], len(got["PATH"]))
	}
}
