package proc

import (
	"context"
	"fmt"
	"time"

	"github.com/xiaolai/ianus-go/pkg/state"
)

// MarkState advances the entry's state machine via pkg/state.StepServer.
// Transitioning to ServerRestarting or ServerStopped detaches and closes the
// underlying process outside the pool lock.
func (p *Pool) MarkState(key ServerKey, ev state.ServerEvent, cause error) state.ServerDecision {
	p.mu.Lock()
	e := p.entries[key]
	if e == nil {
		p.mu.Unlock()
		return state.ServerDecision{NextState: state.ServerStopped}
	}
	dec := p.stepLocked(e, ev, cause)
	var closeSrv *Server
	var leaseID string
	if e.server != nil {
		e.server.setState(dec.NextState)
		if dec.Valid && (dec.NextState == state.ServerRestarting || dec.NextState == state.ServerStopped) {
			closeSrv = e.server
			leaseID = closeSrv.getLeaseID()
			e.server = nil
		}
	}
	serverID, attempts, lastErr := e.serverID, e.attempts, e.lastErr
	var ident ProcessIdentity
	if closeSrv != nil {
		ident = closeSrv.Identity()
	} else if e.server != nil {
		ident = e.server.Identity()
	}
	p.mu.Unlock()

	if closeSrv != nil {
		closeCtx, cancel := context.WithTimeout(context.Background(), p.cfg.KillGrace+postSigKillWait)
		_ = closeSrv.Close(closeCtx)
		cancel()
		if p.cfg.LeaseStore != nil && leaseID != "" {
			status := LeaseStatusReleased
			if ev == state.EvServerCrash || ev == state.EvServerHandshakeFail {
				status = LeaseStatusLost
			}
			_ = p.cfg.LeaseStore.ReleaseLease(context.Background(), leaseID, status)
		}
	}
	if dec.Valid {
		p.notifyState(context.Background(), serverID, key, ident, dec, attempts, lastErr, cause)
	}
	return dec
}

// Stop terminates the server for key and removes its entry from the pool so a
// subsequent Acquire can start cleanly.
func (p *Pool) Stop(ctx context.Context, key ServerKey) error {
	for {
		p.mu.Lock()
		e := p.entries[key]
		if e == nil {
			p.mu.Unlock()
			return nil
		}
		if e.starting != nil {
			wait := e.starting
			p.mu.Unlock()
			select {
			case <-wait:
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		srv := e.server
		serverID := e.serverID
		attempts := e.attempts
		dec := p.stepLocked(e, state.EvServerStop, nil)
		delete(p.entries, key)
		p.mu.Unlock()

		var ident ProcessIdentity
		var closeErr error
		cleanupCtx, cancel := p.cleanupTimeoutCtx(ctx)
		if srv != nil {
			ident = srv.Identity()
			srv.setState(state.ServerStopped)
			closeErr = srv.Close(ctx)
			if p.cfg.LeaseStore != nil {
				if leaseID := srv.getLeaseID(); leaseID != "" {
					_ = p.cfg.LeaseStore.ReleaseLease(cleanupCtx, leaseID, LeaseStatusReleased)
				}
			}
		}
		p.notifyState(cleanupCtx, serverID, key, ident, dec, attempts, "", nil)
		cancel()
		return closeErr
	}
}

// StopAll closes the pool, stops committed servers immediately without waiting
// for pending starts, and waits for any in-flight starts to unwind cleanly.
func (p *Pool) StopAll(ctx context.Context) error {
	p.mu.Lock()
	p.closed = true
	p.mu.Unlock()

	var firstErr error
	for {
		p.mu.Lock()
		if len(p.entries) == 0 {
			p.mu.Unlock()
			return firstErr
		}
		var wait chan struct{}
		keys := make([]ServerKey, 0, len(p.entries))
		for k, e := range p.entries {
			if e.starting != nil {
				if wait == nil {
					wait = e.starting
				}
				continue
			}
			keys = append(keys, k)
		}
		p.mu.Unlock()

		for _, k := range keys {
			if err := p.Stop(ctx, k); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		if len(keys) > 0 {
			continue
		}
		if wait != nil {
			select {
			case <-wait:
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
}

func (p *Pool) onServerExit(srv *Server, info ExitInfo) {
	p.mu.Lock()
	e := p.entries[srv.key]
	if e == nil || e.server != srv || e.st == state.ServerStopped {
		p.mu.Unlock()
		return
	}
	cause := info.Err
	if cause == nil {
		cause = fmt.Errorf("proc: unexpected exit (code=%d, signal=%q)", info.Code, info.Signal)
	}
	dec := p.stepLocked(e, state.EvServerCrash, cause)
	srv.setState(dec.NextState)
	e.server = nil
	serverID, attempts, lastErr := e.serverID, e.attempts, e.lastErr
	leaseID := srv.getLeaseID()
	ident := srv.Identity()
	p.mu.Unlock()

	if p.cfg.LeaseStore != nil && leaseID != "" {
		_ = p.cfg.LeaseStore.ReleaseLease(context.Background(), leaseID, LeaseStatusLost)
	}
	p.notifyState(context.Background(), serverID, srv.key, ident, dec, attempts, lastErr, cause)
}

func (p *Pool) stepLocked(e *poolEntry, ev state.ServerEvent, cause error) state.ServerDecision {
	dec := state.StepServer(state.ServerInput{
		Current:     e.st,
		Event:       ev,
		Attempts:    e.attempts,
		MaxAttempts: p.cfg.Backoff.MaxAttempts,
	})
	if !dec.Valid {
		return dec
	}
	e.st = dec.NextState
	switch dec.AttemptOp {
	case state.AttemptKeep:
	case state.AttemptInc:
		e.attempts++
	case state.AttemptReset:
		e.attempts = 0
	}
	if cause != nil {
		e.lastErr = cause.Error()
	} else if dec.NextState == state.ServerReady || dec.NextState == state.ServerStopped {
		e.lastErr = ""
	}
	if dec.NextState == state.ServerRestarting {
		delayIdx := uint64(0)
		if e.attempts > 0 {
			delayIdx = e.attempts - 1
		}
		e.nextRetryAt = nowFromClock(p.cfg.Clock).Add(p.cfg.Backoff.Delay(delayIdx))
	} else {
		e.nextRetryAt = time.Time{}
	}
	return dec
}

func (p *Pool) notifyState(
	ctx context.Context,
	serverID string,
	key ServerKey,
	ident ProcessIdentity,
	dec state.ServerDecision,
	attempts uint64,
	lastErr string,
	cause error,
) {
	if p.cfg.LeaseStore != nil {
		_ = p.cfg.LeaseStore.UpdateServerPID(ctx, serverID, ident, dec.NextState, attempts, lastErr)
	}
	if p.cfg.OnState != nil {
		p.cfg.OnState(serverID, key, dec, cause)
	}
}
