package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/proc"
	"github.com/xiaolai/ianus-go/pkg/state"
)

type startLockEntry struct {
	mu   sync.Mutex
	refs int
}

func (rt *Runtime) lockServerStart(key proc.ServerKey) func() {
	rt.startLocksMu.Lock()
	entry := rt.startLocks[key]
	if entry == nil {
		entry = &startLockEntry{}
		rt.startLocks[key] = entry
	}
	entry.refs++
	rt.startLocksMu.Unlock()
	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		rt.startLocksMu.Lock()
		entry.refs--
		if entry.refs == 0 && rt.startLocks[key] == entry {
			delete(rt.startLocks, key)
		}
		rt.startLocksMu.Unlock()
	}
}

func (rt *Runtime) cleanupTimeoutCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), rt.cfg.KillGrace+5*time.Second)
}

func (rt *Runtime) startServer(ctx context.Context, accountID string, opts ServerOptions) (ServerInfo, error) {
	rt.mu.Lock()
	if rt.closed {
		rt.mu.Unlock()
		return ServerInfo{}, ErrRuntimeClosed
	}
	rt.startWG.Add(1)
	rt.mu.Unlock()
	defer rt.startWG.Done()

	rp, err := rt.resolveAccountForStart(ctx, accountID, opts.ExpectedGen)
	if err != nil {
		return ServerInfo{}, err
	}
	d, err := rt.resolveDialect(rp.Account.Provider, opts.DialectOverride)
	if err != nil {
		_ = rp.CleanupGrokSock()
		return ServerInfo{}, err
	}
	key := proc.ServerKey{
		Dialect:        string(d.ID()),
		Provider:       string(rp.Account.Provider),
		AccountID:      rp.Account.AccountID,
		IsolationScope: rp.IsolationScope,
	}

	// Serialize check + spawn + attach + initialize per ServerKey so concurrent
	// StartServer calls never attach multiple dialect clients to one subprocess.
	unlock := rt.lockServerStart(key)
	defer unlock()

	rt.mu.Lock()
	if rt.closed {
		rt.mu.Unlock()
		// Avoid deleting a live server's deterministic grok socket dir if one existed.
		return ServerInfo{}, ErrRuntimeClosed
	}
	var stale *attachedServer
	if existing, found := rt.serversByKey[key]; found {
		if _, live := rt.pool.Get(key); live {
			info := snapshotServer(existing)
			rt.mu.Unlock()
			return info, nil
		}
		stale = existing
		delete(rt.servers, existing.srv.ID())
		delete(rt.serversByKey, key)
	}
	rt.mu.Unlock()
	if stale != nil {
		_ = ignoreClosed(stale.client.Close())
		_ = stale.profile.CleanupGrokSock()
		rt.leases.evictServerID(stale.srv.ID())
	}

	bin := opts.BinaryPath
	if bin == "" && rt.cfg.BinaryOverrides != nil {
		bin = rt.cfg.BinaryOverrides[rp.Account.Provider]
	}
	plan, err := d.BuildLaunchPlan(profileToDialect(rp), dialect.LaunchOptions{
		BinaryPath: bin, CWD: opts.CWD, Model: opts.Model, ReasoningEffort: opts.ReasoningEffort,
		AdditionalDirs: opts.AdditionalDirs, NoPersistence: opts.NoPersistence,
		ClaudeBare: opts.ClaudeBare, ExtraFlags: opts.ExtraFlags,
	})
	if err != nil {
		_ = rp.CleanupGrokSock()
		return ServerInfo{}, err
	}
	rt.leases.registerKey(key)
	procSpec := planToProc(plan)
	if rp.Account.Mode == state.IsolationNative && procSpec.Env == nil {
		// proc.LaunchSpec treats nil Env as empty (fail-closed); native mode
		// inherits the scrubbed host environment so native logins work without
		// conflicting vendor API keys or config-dir overrides hijacking auth.
		procSpec.Env = account.ScrubNativeEnv(os.Environ())
	}
	srv, reused, err := rt.pool.Acquire(ctx, key, procSpec)
	if err != nil {
		_ = rp.CleanupGrokSock()
		return ServerInfo{}, err
	}
	if reused {
		rt.mu.Lock()
		if existing, found := rt.servers[srv.ID()]; found {
			info := snapshotServer(existing)
			rt.mu.Unlock()
			return info, nil
		}
		rt.mu.Unlock()
	}

	serverID := srv.ID()
	cb := dialect.Callbacks{
		Sink:          busEventSink{rt: rt},
		OnFirstOutput: rt.handleFirstOutput,
		OnQuotaSignal: func(provider dialect.Provider, method string, raw json.RawMessage) { //nolint:contextcheck // passive telemetry worker outlives startServer ctx
			rt.enqueuePassiveQuotaSignal(serverID, rp.Account.AccountID, account.Provider(provider), rp.Account.Generation, method, raw)
		},
		Approvals: dialect.ApprovalHandlerFunc(func(aCtx context.Context, req dialect.ApprovalRequest) (dialect.ApprovalDecision, error) {
			return rt.handleApprovalRequest(aCtx, serverID, req)
		}),
	}
	client, err := d.Attach(ctx, dialect.Transport{ReadCloser: srv.Stdout(), WriteCloser: srv.Stdin(), StderrRing: srv.StderrBytes}, cb, dialect.AttachOptions{
		ServerID: serverID, AccountID: rp.Account.AccountID, ClientName: opts.ClientName, ClientVersion: opts.ClientVersion,
		MaxFrameBytes: rt.cfg.MaxFrameBytes, MaxJSONDepth: rt.cfg.MaxJSONDepth, Redactor: rt.redactor, Clock: rt.cfg.Clock,
	})
	if err != nil {
		cCtx, cancel := rt.cleanupTimeoutCtx(ctx)
		_ = rt.pool.Stop(cCtx, key)
		cancel()
		_ = rp.CleanupGrokSock()
		return ServerInfo{}, err
	}
	protoInfo, err := client.Initialize(ctx)
	if err != nil {
		// If the child exited on Initialize, let proc.Pool.onServerExit record
		// the crash and preserve restart backoff instead of wiping the entry via Stop.
		exited := false
		if errors.Is(err, dialect.ErrClientClosed) {
			wait := min(rt.cfg.KillGrace, 500*time.Millisecond)
			timer := time.NewTimer(wait)
			select {
			case <-srv.Done():
				exited = true
			case <-timer.C:
			}
			timer.Stop()
		}
		if !exited {
			cCtx, cancel := rt.cleanupTimeoutCtx(ctx)
			_ = rt.pool.Stop(cCtx, key)
			cancel()
		}
		_ = ignoreClosed(client.Close())
		_ = rp.CleanupGrokSock()
		return ServerInfo{}, err
	}

	att := &attachedServer{key: key, srv: srv, client: client, dialect: d, profile: rp, info: protoInfo}
	rt.accountEnvMu.RLock()
	stillValid := true
	var invalidErr error
	if curAcct, gErr := rt.store.GetAccount(ctx, rp.Account.AccountID); gErr != nil {
		stillValid = false
		invalidErr = gErr
	} else if curAcct.Generation != rp.Account.Generation || curAcct.Quarantined || curAcct.AuthState != uint8(state.AuthLoggedIn) {
		stillValid = false
		invalidErr = state.ErrGenerationMismatch
	}
	rt.mu.Lock()
	curPool, poolLive := rt.pool.Get(key)
	isCurrentLive := poolLive && curPool != nil && curPool.ID() == serverID
	if rt.closed || !stillValid || !isCurrentLive {
		isClosed := rt.closed
		rt.mu.Unlock()
		rt.accountEnvMu.RUnlock()
		if isCurrentLive {
			cCtx, cancel := rt.cleanupTimeoutCtx(ctx)
			_ = rt.pool.Stop(cCtx, key)
			cancel()
		}
		_ = ignoreClosed(client.Close())
		_ = rp.CleanupGrokSock()
		if isClosed {
			return ServerInfo{}, ErrRuntimeClosed
		}
		if invalidErr != nil {
			return ServerInfo{}, invalidErr
		}
		return ServerInfo{}, ErrServerNotFound
	}
	rt.servers[serverID] = att
	rt.serversByKey[key] = att
	rt.mu.Unlock()
	rt.accountEnvMu.RUnlock()
	return snapshotServer(att), nil
}

func (rt *Runtime) resolveAccountForStart(ctx context.Context, accountID string, expectedGen int64) (account.ResolvedProfile, error) {
	rt.accountEnvMu.RLock()
	defer rt.accountEnvMu.RUnlock()
	return rt.accounts.Resolve(ctx, accountID, expectedGen)
}

func (rt *Runtime) resolveDialect(provider account.Provider, override dialect.DialectID) (dialect.Dialect, error) {
	p := dialect.Provider(provider)
	if override != "" {
		d, ok := rt.registry.ForProviderDialect(p, override)
		if !ok {
			return nil, fmt.Errorf("%w: %s (dialect %q)", ErrDialectNotFound, provider, override)
		}
		return d, nil
	}
	if provider == account.ProviderClaude && rt.cfg.EnableClaudeACP {
		d, ok := rt.registry.ForProviderDialect(dialect.ProviderClaude, dialect.DialectClaudeACP)
		if !ok {
			return nil, fmt.Errorf("%w: %s (dialect %q)", ErrDialectNotFound, provider, dialect.DialectClaudeACP)
		}
		return d, nil
	}
	d, ok := rt.registry.ForProvider(p)
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrDialectNotFound, provider)
	}
	return d, nil
}
