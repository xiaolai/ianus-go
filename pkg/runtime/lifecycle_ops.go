package runtime

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/approval"
	"github.com/xiaolai/ianus-go/pkg/journal"
	"github.com/xiaolai/ianus-go/pkg/proc"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func (rt *Runtime) stopServer(ctx context.Context, serverID string) error {
	rt.mu.Lock()
	if rt.closed {
		rt.mu.Unlock()
		return ErrRuntimeClosed
	}
	att := rt.servers[serverID]
	rt.mu.Unlock()

	var key proc.ServerKey
	if att != nil {
		key = att.key
	} else {
		found := false
		for _, snap := range rt.pool.List() {
			if snap.ServerID == serverID {
				key = snap.Key
				found = true
				break
			}
		}
		if !found {
			return fmt.Errorf("%w: %s", ErrServerNotFound, serverID)
		}
	}

	unlock := rt.lockServerStart(key)
	defer unlock()

	// Revalidate under the per-key lock so a stale StopServer(A) cannot stop
	// a replacement server B spawned under the same key (while still allowing
	// StopServer(A) to clear an exhausted ServerStopped entry for A).
	matchesPool := false
	for _, snap := range rt.pool.List() {
		if snap.Key == key && snap.ServerID == serverID {
			matchesPool = true
			break
		}
	}
	rt.mu.Lock()
	cur := rt.servers[serverID]
	if cur == nil && !matchesPool {
		rt.mu.Unlock()
		return fmt.Errorf("%w: %s", ErrServerNotFound, serverID)
	}
	if cur != nil {
		delete(rt.servers, serverID)
		if rt.serversByKey[key] == cur {
			delete(rt.serversByKey, key)
		}
	}
	rt.mu.Unlock()

	rt.failServerTurns(ctx, serverID, approval.ErrServerLost)
	rt.approvals.FailServer(serverID, approval.ErrServerLost)

	var errs []error
	if matchesPool {
		if err := rt.pool.Stop(ctx, key); err != nil {
			errs = append(errs, err)
		}
	}
	if cur != nil {
		if err := ignoreClosed(cur.client.Close()); err != nil {
			errs = append(errs, err)
		}
		if err := cur.profile.CleanupGrokSock(); err != nil {
			errs = append(errs, err)
		}
	}
	rt.leases.evictServerID(serverID)
	return errors.Join(errs...)
}

func (rt *Runtime) stopAccountServers(ctx context.Context, accountID string) error {
	seen := make(map[string]struct{})
	var serverIDs []string
	rt.mu.Lock()
	for sid, att := range rt.servers {
		if att.profile.Account.AccountID == accountID {
			seen[sid] = struct{}{}
			serverIDs = append(serverIDs, sid)
		}
	}
	rt.mu.Unlock()
	for _, snap := range rt.pool.List() {
		if snap.Key.AccountID == accountID {
			if _, ok := seen[snap.ServerID]; !ok {
				seen[snap.ServerID] = struct{}{}
				serverIDs = append(serverIDs, snap.ServerID)
			}
		}
	}

	var errs []error
	for _, sid := range serverIDs {
		if err := rt.stopServer(ctx, sid); err != nil && !errors.Is(err, ErrServerNotFound) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (rt *Runtime) closeSession(ctx context.Context, sessionID string) error {
	rt.mu.Lock()
	if rt.closed {
		rt.mu.Unlock()
		return ErrRuntimeClosed
	}
	rt.mu.Unlock()

	sess, err := rt.store.GetSession(ctx, sessionID)
	if err != nil {
		if errors.Is(err, journal.ErrNotFound) {
			return fmt.Errorf("%w: %s", ErrSessionNotFound, sessionID)
		}
		return err
	}
	if state.SessionState(sess.State) == state.SessionClosed {
		rt.mu.Lock()
		delete(rt.sessionDigests, sessionID)
		rt.mu.Unlock()
		return nil
	}

	rt.mu.Lock()
	att := rt.servers[sess.ServerID]
	rt.mu.Unlock()
	if att != nil && sess.NativeID != "" {
		_ = att.client.CloseSession(ctx, sess.NativeID)
	}

	if err := rt.store.UpdateSessionState(ctx, sessionID, 0, uint8(state.SessionClosed), ""); err != nil {
		return err
	}
	rt.mu.Lock()
	delete(rt.sessionDigests, sessionID)
	rt.mu.Unlock()
	return nil
}

func (rt *Runtime) logoutAccount(ctx context.Context, accountID string) (account.Account, int, error) {
	rt.mu.Lock()
	if rt.closed {
		rt.mu.Unlock()
		return account.Account{}, 0, ErrRuntimeClosed
	}
	rt.mu.Unlock()

	rt.accountEnvMu.Lock()
	acct, fenced, err := rt.accounts.Logout(ctx, accountID)
	rt.accountEnvMu.Unlock()
	if err != nil {
		return account.Account{}, 0, err
	}
	stopErr := rt.stopAccountServers(ctx, accountID)
	return acct, fenced, stopErr
}

func (rt *Runtime) quarantineAccount(ctx context.Context, accountID, note string) (account.Account, int, error) {
	rt.mu.Lock()
	if rt.closed {
		rt.mu.Unlock()
		return account.Account{}, 0, ErrRuntimeClosed
	}
	rt.mu.Unlock()

	rt.accountEnvMu.Lock()
	acct, fenced, err := rt.accounts.Quarantine(ctx, accountID, note)
	rt.accountEnvMu.Unlock()
	if err != nil {
		return account.Account{}, 0, err
	}
	stopErr := rt.stopAccountServers(ctx, accountID)
	return acct, fenced, stopErr
}

func (rt *Runtime) closeRuntime(ctx context.Context) error {
	rt.mu.Lock()
	if rt.closed {
		rt.mu.Unlock()
		return nil
	}
	rt.closed = true
	atts := make([]*attachedServer, 0, len(rt.servers))
	for _, att := range rt.servers {
		atts = append(atts, att)
	}
	rt.servers = make(map[string]*attachedServer)
	rt.serversByKey = make(map[proc.ServerKey]*attachedServer)
	rt.sessionDigests = make(map[string]string)
	rt.mu.Unlock()

	// Drain any handleApprovalRequest holding publishMu before failing pending
	// tickets; subsequent requests see rt.closed == true and refuse to register.
	rt.publishMu.Lock()
	rt.mu.Lock()
	turnIDs := make([]string, 0, len(rt.turns))
	for tid := range rt.turns {
		turnIDs = append(turnIDs, tid)
	}
	rt.mu.Unlock()
	for _, tid := range turnIDs {
		rt.approvals.FailTurn(tid, approval.ErrTurnCancelled)
	}
	for _, att := range atts {
		rt.approvals.FailServer(att.srv.ID(), approval.ErrServerLost)
	}
	rt.publishMu.Unlock()

	var firstErr error
	if err := rt.pool.StopAll(ctx); err != nil && firstErr == nil {
		firstErr = err
	}
	rt.startWG.Wait()
	for _, att := range atts {
		if err := ignoreClosed(att.client.Close()); err != nil && firstErr == nil {
			firstErr = err
		}
		if err := att.profile.CleanupGrokSock(); err != nil && firstErr == nil {
			firstErr = err
		}
		rt.leases.evictServerID(att.srv.ID())
	}
	rt.stopPassiveQuotaWorker()
	rt.bus.Close()
	if err := rt.store.Close(); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}

// ignoreClosed suppresses os.ErrClosed returned by dialect transports whose
// underlying *os.File pipes were already closed by proc.Pool.StopAll.
func ignoreClosed(err error) error {
	if err == nil || errors.Is(err, os.ErrClosed) {
		if err == nil {
			return nil
		}
		if multi, ok := err.(interface{ Unwrap() []error }); ok {
			var keep []error
			for _, sub := range multi.Unwrap() {
				if sub != nil && !errors.Is(sub, os.ErrClosed) {
					keep = append(keep, sub)
				}
			}
			return errors.Join(keep...)
		}
		return nil
	}
	return err
}
