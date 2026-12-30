package proc

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xiaolai/ianus-go/pkg/state"
)

type poolEntry struct {
	key         ServerKey
	serverID    string
	st          state.ServerState
	attempts    uint64
	nextRetryAt time.Time
	lastErr     string
	server      *Server
	starting    chan struct{}
}

// Pool manages warm, long-lived server subprocesses keyed by ServerKey.
// Concurrent Acquire calls for the same key serialize startup so at most one
// process spawns, healthy warm servers are reused across turns, and crashed
// servers follow bounded exponential backoff without replaying turns.
type Pool struct {
	cfg    PoolConfig
	nextID atomic.Uint64

	mu      sync.Mutex
	closed  bool
	entries map[ServerKey]*poolEntry
}

// NewPool constructs a Pool with defaults filled in for zero-value config fields.
func NewPool(cfg PoolConfig) *Pool {
	if cfg.KillGrace <= 0 {
		cfg.KillGrace = DefaultKillGrace
	}
	if cfg.StderrCap <= 0 {
		cfg.StderrCap = DefaultStderrRingBytes
	}
	if cfg.Backoff.MaxAttempts == 0 {
		cfg.Backoff.MaxAttempts = DefaultMaxAttempts
	}
	return &Pool{
		cfg:     cfg,
		entries: make(map[ServerKey]*poolEntry),
	}
}

// Acquire returns a healthy warm server for key or spawns a fresh one.
// Concurrent callers for the same key wait for the single in-flight start.
// Returns ErrServerRestarting during backoff and ErrServerStopped once the
// restart budget is exhausted (call Stop to clear an exhausted entry).
func (p *Pool) Acquire(ctx context.Context, key ServerKey, spec LaunchSpec) (*Server, bool, error) {
	if err := key.validate(); err != nil {
		return nil, false, err
	}
	if err := spec.validate(); err != nil {
		return nil, false, err
	}

	for {
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return nil, false, ErrPoolClosed
		}

		e := p.entries[key]
		if e != nil && e.starting != nil {
			wait := e.starting
			p.mu.Unlock()
			select {
			case <-wait:
				continue
			case <-ctx.Done():
				return nil, false, ctx.Err()
			}
		}

		if e != nil && e.server != nil && (e.st == state.ServerReady || e.st == state.ServerDegraded || e.st == state.ServerStarting) {
			if _, exited := e.server.getExitInfo(); !exited {
				srv := e.server
				if e.st == state.ServerStarting && e.attempts > 0 {
					stableAfter := p.cfg.Backoff.Delay(0)
					if nowFromClock(p.cfg.Clock).Sub(srv.startedAt) >= stableAfter {
						dec := p.stepLocked(e, state.EvServerHandshakeOK, nil)
						srv.setState(dec.NextState)
						serverID, attempts, lastErr, ident := e.serverID, e.attempts, e.lastErr, srv.Identity()
						p.mu.Unlock()
						p.notifyState(ctx, serverID, key, ident, dec, attempts, lastErr, nil)
						return srv, true, nil
					}
				}
				p.mu.Unlock()
				return srv, true, nil
			}
			// Wait for waitLoop to finish group cleanup, onServerExit crash
			// accounting, and lease release before retrying or spawning.
			wait := e.server.exitReconciled
			p.mu.Unlock()
			select {
			case <-wait:
				continue
			case <-ctx.Done():
				return nil, false, ctx.Err()
			}
		}

		if e == nil {
			e = &poolEntry{
				key:      key,
				serverID: p.allocServerID(),
				st:       state.ServerStarting,
			}
			p.entries[key] = e
		} else {
			if e.st == state.ServerStopped {
				p.mu.Unlock()
				return nil, false, ErrServerStopped
			}
			if e.st == state.ServerRestarting {
				now := nowFromClock(p.cfg.Clock)
				if !e.nextRetryAt.IsZero() && now.Before(e.nextRetryAt) {
					wait := e.nextRetryAt.Sub(now)
					p.mu.Unlock()
					return nil, false, fmt.Errorf("%w: retry after %s", ErrServerRestarting, wait)
				}
				dec := p.stepLocked(e, state.EvServerRetryTimer, nil)
				if dec.NextState == state.ServerStopped {
					p.mu.Unlock()
					p.notifyState(ctx, e.serverID, key, ProcessIdentity{}, dec, e.attempts, e.lastErr, ErrServerStopped)
					return nil, false, ErrServerStopped
				}
			}
			e.serverID = p.allocServerID()
			e.st = state.ServerStarting
		}

		startCh := make(chan struct{})
		e.starting = startCh
		serverID := e.serverID
		p.mu.Unlock()

		srv, reused, err := p.spawnAndCommit(ctx, e, serverID, key, spec, startCh)
		if err != nil {
			return nil, false, err
		}
		return srv, reused, nil
	}
}

func (p *Pool) spawnAndCommit(
	ctx context.Context,
	e *poolEntry,
	serverID string,
	key ServerKey,
	spec LaunchSpec,
	startCh chan struct{},
) (*Server, bool, error) {
	finishStart := func() {
		e.starting = nil
		close(startCh)
	}

	srv, err := startServer(ctx, serverOptions{
		serverID:  serverID,
		key:       key,
		spec:      spec,
		killGrace: p.cfg.KillGrace,
		stderrCap: p.cfg.StderrCap,
		clock:     p.cfg.Clock,
		redactor:  p.cfg.Redactor,
		redactFn:  p.cfg.RedactFunc,
		onStderr:  p.cfg.OnStderr,
		onExit:    p.onServerExit,
	})
	if err != nil {
		p.mu.Lock()
		dec := p.stepLocked(e, state.EvServerHandshakeFail, err)
		attempts, lastErr := e.attempts, e.lastErr
		if p.closed && p.entries[key] == e {
			delete(p.entries, key)
		}
		finishStart()
		p.mu.Unlock()
		p.notifyState(ctx, serverID, key, ProcessIdentity{}, dec, attempts, lastErr, err)
		return nil, false, err
	}

	var leaseID string
	if p.cfg.LeaseStore != nil {
		leaseID, err = p.cfg.LeaseStore.AcquireLease(ctx, serverID, "", srv.Identity(), "server:"+key.String())
		if err != nil {
			cleanupCtx, cancel := p.cleanupTimeoutCtx(ctx)
			defer cancel()
			_ = srv.Close(cleanupCtx)
			p.mu.Lock()
			dec := p.stepLocked(e, state.EvServerHandshakeFail, err)
			attempts, lastErr := e.attempts, e.lastErr
			if p.closed && p.entries[key] == e {
				delete(p.entries, key)
			}
			finishStart()
			p.mu.Unlock()
			p.notifyState(cleanupCtx, serverID, key, ProcessIdentity{}, dec, attempts, lastErr, err)
			return nil, false, fmt.Errorf("proc: acquire lease: %w", err)
		}
		srv.setLeaseID(leaseID)
	}

	p.mu.Lock()
	if p.closed || p.entries[key] != e {
		p.mu.Unlock()
		// Close subprocess and release lease before closing startCh so StopAll
		// never returns while this in-flight spawn is still tearing down.
		cleanupCtx, cancel := p.cleanupTimeoutCtx(ctx)
		_ = srv.Close(cleanupCtx)
		if p.cfg.LeaseStore != nil && leaseID != "" {
			_ = p.cfg.LeaseStore.ReleaseLease(cleanupCtx, leaseID, LeaseStatusReleased)
		}
		cancel()
		p.mu.Lock()
		if p.closed && p.entries[key] == e {
			delete(p.entries, key)
		}
		finishStart()
		p.mu.Unlock()
		return nil, false, ErrPoolClosed
	}

	e.server = srv
	if info, exited := srv.getExitInfo(); exited {
		failErr := fmt.Errorf("proc: server exited during startup (code=%d): %w", info.Code, info.Err)
		dec := p.stepLocked(e, state.EvServerHandshakeFail, failErr)
		srv.setState(dec.NextState)
		e.server = nil
		attempts, lastErr := e.attempts, e.lastErr
		p.mu.Unlock()
		cleanupCtx, cancel := p.cleanupTimeoutCtx(ctx)
		defer cancel()
		_ = srv.Close(cleanupCtx)
		if p.cfg.LeaseStore != nil && leaseID != "" {
			_ = p.cfg.LeaseStore.ReleaseLease(cleanupCtx, leaseID, LeaseStatusLost)
		}
		p.mu.Lock()
		finishStart()
		p.mu.Unlock()
		p.notifyState(cleanupCtx, serverID, key, srv.Identity(), dec, attempts, lastErr, failErr)
		return nil, false, failErr
	}

	// On initial spawn (attempts == 0) transition straight to ServerReady.
	// On crash-recovery retries (attempts > 0), keep ServerStarting so an
	// immediate crash-loop increments attempts instead of resetting to 0 until
	// the caller confirms EvServerHandshakeOK or the server stays alive past
	// Backoff.Delay(0).
	if e.attempts > 0 {
		attempts, lastErr := e.attempts, e.lastErr
		ident := srv.Identity()
		dec := state.ServerDecision{Valid: true, NextState: state.ServerStarting}
		finishStart()
		p.mu.Unlock()
		p.notifyState(ctx, serverID, key, ident, dec, attempts, lastErr, nil)
		return srv, false, nil
	}

	dec := p.stepLocked(e, state.EvServerHandshakeOK, nil)
	srv.setState(dec.NextState)
	attempts, lastErr := e.attempts, e.lastErr
	ident := srv.Identity()
	finishStart()
	p.mu.Unlock()

	p.notifyState(ctx, serverID, key, ident, dec, attempts, lastErr, nil)
	return srv, false, nil
}

// Get returns the currently tracked live server for key without spawning.
func (p *Pool) Get(key ServerKey) (*Server, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	e := p.entries[key]
	if e == nil || e.server == nil || e.st == state.ServerStopped || e.st == state.ServerRestarting {
		return nil, false
	}
	if _, exited := e.server.getExitInfo(); exited {
		return nil, false
	}
	return e.server, true
}

// List returns immutable snapshots of all tracked server entries.
func (p *Pool) List() []ServerSnapshot {
	p.mu.Lock()
	defer p.mu.Unlock()

	out := make([]ServerSnapshot, 0, len(p.entries))
	for _, e := range p.entries {
		snap := ServerSnapshot{
			ServerID:        e.serverID,
			Key:             e.key,
			State:           e.st,
			RestartAttempts: e.attempts,
			LastError:       e.lastErr,
		}
		if e.server != nil {
			snap.Identity = e.server.Identity()
			snap.StartedAt = e.server.startedAt
		}
		out = append(out, snap)
	}
	return out
}

func (p *Pool) cleanupTimeoutCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	grace := p.cfg.KillGrace
	if grace <= 0 {
		grace = DefaultKillGrace
	}
	return context.WithTimeout(context.WithoutCancel(ctx), grace+5*time.Second)
}

func (p *Pool) allocServerID() string {
	prefix := p.cfg.IDPrefix
	if prefix == "" {
		prefix = "srv"
	}
	return fmt.Sprintf("%s-%d", prefix, p.nextID.Add(1))
}
