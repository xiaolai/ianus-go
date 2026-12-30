package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/quota"
	"github.com/xiaolai/ianus-go/pkg/state"
)

type forkStubDialect struct {
	stubDialect
	forkSupported bool
	startSeq      atomic.Int64
	forkSeq       atomic.Int64
	forkCalls     atomic.Int64
}

func (d *forkStubDialect) Capabilities() dialect.Capabilities {
	return dialect.Capabilities{
		Resume: true,
		Fork:   d.forkSupported,
	}
}

func (d *forkStubDialect) Attach(_ context.Context, _ dialect.Transport, cb dialect.Callbacks, _ dialect.AttachOptions) (dialect.SessionClient, error) {
	d.attachCnt.Add(1)
	return &forkStubClient{
		stubClient: stubClient{d: &d.stubDialect, cb: cb},
		fd:         d,
	}, nil
}

type forkStubClient struct {
	stubClient
	fd *forkStubDialect
}

func (c *forkStubClient) Initialize(context.Context) (dialect.ServerInfo, error) {
	return dialect.ServerInfo{
		Name:         string(c.d.provider),
		Capabilities: c.fd.Capabilities(),
	}, nil
}

func (c *forkStubClient) StartSession(context.Context, dialect.StartSessionRequest) (string, error) {
	return fmt.Sprintf("native-%d", c.fd.startSeq.Add(1)), nil
}

func (c *forkStubClient) ForkSession(_ context.Context, req dialect.ForkSessionRequest) (string, error) {
	c.fd.forkCalls.Add(1)
	if !c.fd.forkSupported {
		return "", ErrUnsupportedCapability
	}
	return fmt.Sprintf("fork-%d-%s", c.fd.forkSeq.Add(1), req.SourceNativeID), nil
}

func TestRuntimeForkSessionAndFencing(t *testing.T) {
	ctx := t.Context()
	d := &forkStubDialect{
		stubDialect:   stubDialect{id: dialect.DialectACP, provider: dialect.ProviderAgy},
		forkSupported: true,
	}
	rt := openStubRuntime(t, &d.stubDialect, 64)
	rt.registry = dialect.NewRegistry(d)
	defer func() { _ = rt.Close(context.Background()) }()

	acct, err := rt.RegisterAccount(ctx, RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "fork-acct", Provider: account.ProviderAgy, Mode: state.IsolationIsolated, AuthState: state.AuthLoggedIn,
		},
	})
	if err != nil {
		t.Fatalf("RegisterAccount: %v", err)
	}
	src, err := rt.OpenSession(ctx, OpenSessionRequest{AccountID: acct.AccountID, CWD: "/tmp/src"})
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}

	sub := rt.Subscribe(activity.FilterAll())
	defer sub.Close()

	forked, err := rt.ForkSession(ctx, ForkSessionRequest{SourceSessionID: src.SessionID})
	if err != nil {
		t.Fatalf("ForkSession: %v", err)
	}
	if forked.SessionID == "" || forked.SessionID == src.SessionID {
		t.Fatalf("expected distinct forked session id, got %q", forked.SessionID)
	}
	if forked.ServerID != src.ServerID || forked.AccountID != src.AccountID || forked.AccountGeneration != src.AccountGeneration {
		t.Fatalf("forked metadata mismatch: forked=%+v src=%+v", forked, src)
	}
	if forked.CWD != "/tmp/src" || forked.NativeID == "" || forked.NativeID == src.NativeID {
		t.Fatalf("unexpected forked CWD/NativeID: %+v", forked)
	}

	persisted, err := rt.store.GetSession(ctx, forked.SessionID)
	if err != nil {
		t.Fatalf("GetSession(forked): %v", err)
	}
	if persisted.NativeID != forked.NativeID || persisted.State != uint8(state.SessionActive) {
		t.Fatalf("persisted forked session mismatch: %+v", persisted)
	}

	// Verify KindSessionState activity emitted with forked_from_session_id.
	var sawForkEvent bool
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !sawForkEvent {
		select {
		case env := <-sub.Events():
			if env.SessionID == forked.SessionID && env.Kind == activity.KindSessionState {
				var p map[string]any
				if json.Unmarshal(env.Payload, &p) == nil && p["forked_from_session_id"] == src.SessionID {
					sawForkEvent = true
				}
			}
		case <-time.After(20 * time.Millisecond):
		}
	}
	if !sawForkEvent {
		t.Fatal("expected KindSessionState activity with forked_from_session_id")
	}

	// Closed source session cannot be forked.
	if err := rt.CloseSession(ctx, forked.SessionID); err != nil {
		t.Fatalf("CloseSession: %v", err)
	}
	if _, err := rt.ForkSession(ctx, ForkSessionRequest{SourceSessionID: forked.SessionID}); !errors.Is(err, ErrSessionNotFound) {
		t.Fatalf("forking closed session err = %v, want ErrSessionNotFound", err)
	}

	// Stale generation fencing: bump generation in account store while server still exists in map.
	if _, _, err := rt.accounts.Logout(ctx, acct.AccountID); err != nil {
		t.Fatalf("Logout: %v", err)
	}
	if _, err := rt.ForkSession(ctx, ForkSessionRequest{SourceSessionID: src.SessionID}); !errors.Is(err, state.ErrGenerationMismatch) && !errors.Is(err, state.ErrAccountUnauthenticated) {
		t.Fatalf("stale generation ForkSession err = %v, want ErrGenerationMismatch or ErrAccountUnauthenticated", err)
	}

	// Quarantine fencing: quarantine account directly and verify ForkSession rejects it.
	acct2, err := rt.RegisterAccount(ctx, RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "fork-q", Provider: account.ProviderAgy, Mode: state.IsolationIsolated, AuthState: state.AuthLoggedIn,
		},
	})
	if err != nil {
		t.Fatalf("RegisterAccount acct2: %v", err)
	}
	src2, err := rt.OpenSession(ctx, OpenSessionRequest{AccountID: acct2.AccountID, CWD: "/tmp/q"})
	if err != nil {
		t.Fatalf("OpenSession src2: %v", err)
	}
	if _, _, err := rt.accounts.Quarantine(ctx, acct2.AccountID, "compromised"); err != nil {
		t.Fatalf("Quarantine: %v", err)
	}
	if _, err := rt.ForkSession(ctx, ForkSessionRequest{SourceSessionID: src2.SessionID}); !errors.Is(err, state.ErrAccountQuarantined) {
		t.Fatalf("quarantined ForkSession err = %v, want ErrAccountQuarantined", err)
	}
}

func TestRuntimeForkSessionUnsupportedCapability(t *testing.T) {
	ctx := t.Context()

	// Case 1: Dialect implements ForkClient, but server Capabilities.Fork == false.
	dNoCap := &forkStubDialect{
		stubDialect:   stubDialect{id: dialect.DialectACP, provider: dialect.ProviderGrok},
		forkSupported: false,
	}
	rt1 := openStubRuntime(t, &dNoCap.stubDialect, 64)
	rt1.registry = dialect.NewRegistry(dNoCap)
	defer func() { _ = rt1.Close(context.Background()) }()

	a1, err := rt1.RegisterAccount(ctx, RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{AccountID: "g-nocap", Provider: account.ProviderGrok, Mode: state.IsolationIsolated, AuthState: state.AuthLoggedIn},
	})
	if err != nil {
		t.Fatal(err)
	}
	s1, err := rt1.OpenSession(ctx, OpenSessionRequest{AccountID: a1.AccountID, CWD: "/tmp"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rt1.ForkSession(ctx, ForkSessionRequest{SourceSessionID: s1.SessionID}); !errors.Is(err, ErrUnsupportedCapability) {
		t.Fatalf("ForkSession (!Capabilities.Fork) err = %v, want ErrUnsupportedCapability", err)
	}
	if dNoCap.forkCalls.Load() != 0 {
		t.Fatalf("expected 0 ForkClient calls when !Capabilities.Fork, got %d", dNoCap.forkCalls.Load())
	}

	// Case 2: Dialect does NOT implement ForkClient at all.
	dPlain := &stubDialect{id: dialect.DialectClaudeStream, provider: dialect.ProviderClaude}
	rt2 := openStubRuntime(t, dPlain, 64)
	defer func() { _ = rt2.Close(context.Background()) }()
	a2, err := rt2.RegisterAccount(ctx, RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{AccountID: "c-plain", Provider: account.ProviderClaude, Mode: state.IsolationIsolated, AuthState: state.AuthLoggedIn},
	})
	if err != nil {
		t.Fatal(err)
	}
	s2, err := rt2.OpenSession(ctx, OpenSessionRequest{AccountID: a2.AccountID, CWD: "/tmp"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rt2.ForkSession(ctx, ForkSessionRequest{SourceSessionID: s2.SessionID}); !errors.Is(err, ErrUnsupportedCapability) {
		t.Fatalf("ForkSession (non-ForkClient) err = %v, want ErrUnsupportedCapability", err)
	}
}

func TestMaxSessionsPerServerEnforcement(t *testing.T) {
	ctx := t.Context()
	d := &forkStubDialect{
		stubDialect:   stubDialect{id: dialect.DialectACP, provider: dialect.ProviderAgy},
		forkSupported: true,
	}
	rt := openStubRuntime(t, &d.stubDialect, 64)
	rt.registry = dialect.NewRegistry(d)
	rt.cfg.MaxSessionsPerServer = map[dialect.DialectID]int{dialect.DialectACP: 2}
	defer func() { _ = rt.Close(context.Background()) }()

	acct, err := rt.RegisterAccount(ctx, RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{AccountID: "cap-acct", Provider: account.ProviderAgy, Mode: state.IsolationIsolated, AuthState: state.AuthLoggedIn},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Concurrent burst of 5 OpenSession calls with limit=2: exactly 2 succeed, 3 hit ErrServerCapacityExceeded.
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		opened  []Session
		capErrs int
	)
	for range 5 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s, oErr := rt.OpenSession(ctx, OpenSessionRequest{AccountID: acct.AccountID, CWD: "/tmp"})
			mu.Lock()
			defer mu.Unlock()
			if oErr == nil {
				opened = append(opened, s)
			} else if errors.Is(oErr, ErrServerCapacityExceeded) {
				capErrs++
			} else {
				t.Errorf("unexpected OpenSession err: %v", oErr)
			}
		}()
	}
	wg.Wait()
	if len(opened) != 2 || capErrs != 3 {
		t.Fatalf("burst result: opened=%d capErrs=%d, want 2 and 3", len(opened), capErrs)
	}

	// ForkSession also enforces MaxSessionsPerServer.
	if _, err := rt.ForkSession(ctx, ForkSessionRequest{SourceSessionID: opened[0].SessionID}); !errors.Is(err, ErrServerCapacityExceeded) {
		t.Fatalf("ForkSession at capacity err = %v, want ErrServerCapacityExceeded", err)
	}

	// Closing one session frees a slot so ForkSession succeeds.
	if err := rt.CloseSession(ctx, opened[1].SessionID); err != nil {
		t.Fatalf("CloseSession: %v", err)
	}
	forked, err := rt.ForkSession(ctx, ForkSessionRequest{SourceSessionID: opened[0].SessionID})
	if err != nil {
		t.Fatalf("ForkSession after CloseSession: %v", err)
	}
	if forked.ServerID != opened[0].ServerID {
		t.Fatalf("expected fork on same server %q, got %q", opened[0].ServerID, forked.ServerID)
	}
}

func TestClaudeDialectSelectionAndGeminiProbe(t *testing.T) {
	ctx := t.Context()

	// Verify DefaultRegistry keeps claudestream-v1 as default for claude and registers gemini + claude-acp-v1.
	reg := DefaultRegistry()
	if d, ok := reg.ForProvider(dialect.ProviderClaude); !ok || d.ID() != dialect.DialectClaudeStream {
		t.Fatalf("DefaultRegistry ForProvider(claude) = (%v, %v), want claudestream-v1", d, ok)
	}
	if d, ok := reg.ForProviderDialect(dialect.ProviderClaude, dialect.DialectClaudeACP); !ok || d.ID() != dialect.DialectClaudeACP {
		t.Fatalf("DefaultRegistry ForProviderDialect(claude, claude-acp-v1) = (%v, %v)", d, ok)
	}
	if d, ok := reg.ForProvider(dialect.ProviderGemini); !ok || d.ID() != dialect.DialectACP {
		t.Fatalf("DefaultRegistry ForProvider(gemini) = (%v, %v), want acp-v1", d, ok)
	}

	// Verify resolveDialect respects default, Config.EnableClaudeACP, and ServerOptions.DialectOverride.
	rtDefault := openStubRuntime(t, &stubDialect{id: "unused", provider: dialect.ProviderCodex}, 64)
	rtDefault.registry = reg
	defer func() { _ = rtDefault.Close(context.Background()) }()

	d, err := rtDefault.resolveDialect(account.ProviderClaude, "")
	if err != nil || d.ID() != dialect.DialectClaudeStream {
		t.Fatalf("default claude dialect = (%v, %v), want claudestream-v1", d, err)
	}
	d, err = rtDefault.resolveDialect(account.ProviderClaude, dialect.DialectClaudeACP)
	if err != nil || d.ID() != dialect.DialectClaudeACP {
		t.Fatalf("override claude-acp dialect = (%v, %v), want claude-acp-v1", d, err)
	}
	if _, err := rtDefault.resolveDialect(account.ProviderClaude, dialect.DialectCodexApp); !errors.Is(err, ErrDialectNotFound) {
		t.Fatalf("mismatched override err = %v, want ErrDialectNotFound", err)
	}

	rtOptIn := openStubRuntime(t, &stubDialect{id: "unused", provider: dialect.ProviderCodex}, 64)
	rtOptIn.registry = reg
	rtOptIn.cfg.EnableClaudeACP = true
	defer func() { _ = rtOptIn.Close(context.Background()) }()

	d, err = rtOptIn.resolveDialect(account.ProviderClaude, "")
	if err != nil || d.ID() != dialect.DialectClaudeACP {
		t.Fatalf("EnableClaudeACP=true default = (%v, %v), want claude-acp-v1", d, err)
	}
	d, err = rtOptIn.resolveDialect(account.ProviderClaude, dialect.DialectClaudeStream)
	if err != nil || d.ID() != dialect.DialectClaudeStream {
		t.Fatalf("EnableClaudeACP=true explicit override to claudestream-v1 = (%v, %v)", d, err)
	}

	// ProbeAccount + Doctor for missing gemini binary must fail closed cleanly with AvailabilityUnavailable.
	cfg := DefaultConfig()
	cfg.HomeDir = t.TempDir()
	cfg.GOOS = "darwin"
	cfg.BinaryOverrides = map[account.Provider]string{
		account.ProviderGemini: filepath.Join(t.TempDir(), "missing-gemini"),
	}
	rtGem, err := Open(ctx, cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = rtGem.Close(context.Background()) }()

	gemAcct, err := rtGem.RegisterAccount(ctx, RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "gem-rt-1",
			Provider:  account.ProviderGemini,
			Mode:      state.IsolationIsolated,
			AuthState: state.AuthLoggedIn,
		},
	})
	if err != nil {
		t.Fatalf("RegisterAccount gemini: %v", err)
	}
	obs, err := rtGem.ProbeAccount(ctx, gemAcct.AccountID, ProbeOptions{})
	if err != nil {
		t.Fatalf("ProbeAccount gemini: %v", err)
	}
	if obs.Availability != quota.AvailabilityUnavailable {
		t.Fatalf("gemini ProbeAccount Availability = %q, want AvailabilityUnavailable (err=%q)", obs.Availability, obs.Error)
	}
	doc, err := rtGem.Doctor(ctx)
	if err != nil {
		t.Fatalf("Doctor: %v", err)
	}
	if _, ok := doc.Binaries["gemini"]; !ok {
		t.Fatalf("Doctor Binaries missing gemini key: %+v", doc.Binaries)
	}
	var hasGeminiCap bool
	for _, c := range doc.Capabilities {
		if c.Provider == account.ProviderGemini {
			hasGeminiCap = true
			break
		}
	}
	if !hasGeminiCap {
		t.Fatalf("Doctor Capabilities missing gemini: %+v", doc.Capabilities)
	}
	_ = slices.Contains([]string{}, "")
}

type stressStartDialect struct {
	forkStubDialect
}

func (d *stressStartDialect) Attach(_ context.Context, _ dialect.Transport, cb dialect.Callbacks, _ dialect.AttachOptions) (dialect.SessionClient, error) {
	d.attachCnt.Add(1)
	return &stressStartClient{
		forkStubClient: forkStubClient{
			stubClient: stubClient{d: &d.stubDialect, cb: cb},
			fd:         &d.forkStubDialect,
		},
	}, nil
}

type stressStartClient struct {
	forkStubClient
}

func (c *stressStartClient) StartSession(ctx context.Context, req dialect.StartSessionRequest) (string, error) {
	time.Sleep(time.Millisecond)
	return c.forkStubClient.StartSession(ctx, req)
}

func (c *stressStartClient) ForkSession(ctx context.Context, req dialect.ForkSessionRequest) (string, error) {
	time.Sleep(time.Millisecond)
	return c.forkStubClient.ForkSession(ctx, req)
}

func TestMaxSessionsPerServerOneConcurrentStress(t *testing.T) {
	ctx := t.Context()
	d := &stressStartDialect{
		forkStubDialect: forkStubDialect{
			stubDialect:   stubDialect{id: dialect.DialectACP, provider: dialect.ProviderAgy},
			forkSupported: true,
		},
	}
	rt := openStubRuntime(t, &d.stubDialect, 64)
	rt.registry = dialect.NewRegistry(d)
	rt.cfg.MaxSessionsPerServer = map[dialect.DialectID]int{dialect.DialectACP: 1}
	defer func() { _ = rt.Close(context.Background()) }()

	acct, err := rt.RegisterAccount(ctx, RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "cap-stress", Provider: account.ProviderAgy, Mode: state.IsolationIsolated, AuthState: state.AuthLoggedIn,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	const (
		rounds  = 20
		workers = 12
	)
	for round := range rounds {
		var (
			wg      sync.WaitGroup
			mu      sync.Mutex
			opened  []Session
			capErrs int
			startCh = make(chan struct{})
		)
		for range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-startCh
				s, oErr := rt.OpenSession(ctx, OpenSessionRequest{AccountID: acct.AccountID, CWD: "/tmp"})
				mu.Lock()
				defer mu.Unlock()
				if oErr == nil {
					opened = append(opened, s)
				} else if errors.Is(oErr, ErrServerCapacityExceeded) {
					capErrs++
				} else {
					t.Errorf("round %d unexpected OpenSession err: %v", round, oErr)
				}
			}()
		}
		close(startCh)
		wg.Wait()

		if len(opened) != 1 || capErrs != workers-1 {
			t.Fatalf("round %d: opened=%d capErrs=%d, want 1 and %d", round, len(opened), capErrs, workers-1)
		}
		active, err := rt.store.CountActiveSessionsForServer(ctx, opened[0].ServerID)
		if err != nil {
			t.Fatalf("round %d CountActiveSessionsForServer: %v", round, err)
		}
		if active != 1 {
			t.Fatalf("round %d active sessions = %d, want 1", round, active)
		}
		if err := rt.CloseSession(ctx, opened[0].SessionID); err != nil {
			t.Fatalf("round %d CloseSession: %v", round, err)
		}
	}
}
