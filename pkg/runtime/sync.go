package runtime

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/journal"
	"github.com/xiaolai/ianus-go/pkg/state"
	ianussync "github.com/xiaolai/ianus-go/pkg/sync"
)

// ErrReadOnlyJournal is returned when a mutating Runtime method is called on a
// Runtime opened with Config.ReadOnly.
var ErrReadOnlyJournal = errors.New("runtime: journal is open read-only")

// DefaultNativeDir returns the default vendor configuration directory under the
// current user's home directory for provider.
func DefaultNativeDir(provider account.Provider) (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("runtime: resolve user home dir: %w", err)
	}
	var rel string
	switch provider {
	case account.ProviderCodex:
		rel = ".codex"
	case account.ProviderAgy, account.ProviderGemini:
		rel = ".gemini"
	case account.ProviderGrok:
		rel = ".grok"
	case account.ProviderClaude:
		rel = ".claude"
	default:
		return "", fmt.Errorf("%w: %q", ianussync.ErrUnsupportedProvider, provider)
	}
	return filepath.Join(home, rel), nil
}

// journalCheckpointAdapter implements pkg/sync.CheckpointStore over *journal.Store.
type journalCheckpointAdapter struct {
	store    *journal.Store
	readOnly bool
}

func (a *journalCheckpointAdapter) GetCheckpoint(ctx context.Context, checkpointID string) (ianussync.Checkpoint, bool, error) {
	if a == nil || a.store == nil {
		return ianussync.Checkpoint{}, false, nil
	}
	rec, err := a.store.GetImportCheckpoint(ctx, checkpointID)
	if errors.Is(err, journal.ErrNotFound) {
		return ianussync.Checkpoint{}, false, nil
	}
	if err != nil {
		return ianussync.Checkpoint{}, false, err
	}
	return ianussync.Checkpoint{
		CheckpointID:   rec.CheckpointID,
		Provider:       rec.Provider,
		AccountID:      rec.AccountID,
		SourcePathHash: rec.SourcePathHash,
		CursorToken:    rec.CursorToken,
		ItemsImported:  rec.ItemsImported,
		LastDigest:     rec.LastDigest,
		UpdatedAt:      rec.UpdatedAt,
	}, true, nil
}

func (a *journalCheckpointAdapter) SaveCheckpoint(ctx context.Context, cp ianussync.Checkpoint) error {
	if a == nil || a.store == nil {
		return nil
	}
	if a.readOnly {
		return ErrReadOnlyJournal
	}
	_, err := a.store.UpsertImportCheckpoint(ctx, journal.ImportCheckpointRecord{
		CheckpointID:   cp.CheckpointID,
		Provider:       cp.Provider,
		AccountID:      cp.AccountID,
		SourcePathHash: cp.SourcePathHash,
		CursorToken:    cp.CursorToken,
		ItemsImported:  cp.ItemsImported,
		LastDigest:     cp.LastDigest,
	})
	return err
}

// PreviewSync inspects native files against <HomeRoot>/engines/<provider>/<account_id>/
// and existing import checkpoints strictly read-only (zero DB mutations, zero dest writes).
//
// Caveat: pkg/sync scans file contents via activity.Redactor. Because
// activity.kvSecretRe matches "session_id:" as a secret key, allowlisted files
// containing literal `"session_id": "..."` fail closed as deny/secret_canary.
func (rt *Runtime) PreviewSync(ctx context.Context, req ianussync.Request) (ianussync.Plan, error) {
	rt.mu.Lock()
	closed := rt.closed
	rt.mu.Unlock()
	if closed {
		return ianussync.Plan{}, ErrRuntimeClosed
	}
	resolved, err := rt.fillSyncRequest(req, true)
	if err != nil {
		return ianussync.Plan{}, err
	}
	return ianussync.Preview(ctx, resolved)
}

// SyncFromNative performs a strictly one-way, non-secret copy from req.NativeDir
// into <HomeRoot>/engines/<provider>/<account_id>/, recording import checkpoints
// in SQLite. Returns ErrReadOnlyJournal when the Runtime was opened read-only.
//
// Caveat: pkg/sync scans file contents via activity.Redactor. Because
// activity.kvSecretRe matches "session_id:" as a secret key, allowlisted files
// containing literal `"session_id": "..."` fail closed as deny/secret_canary.
func (rt *Runtime) SyncFromNative(ctx context.Context, req ianussync.Request) (ianussync.Result, error) {
	rt.mu.Lock()
	closed := rt.closed
	rt.mu.Unlock()
	if closed {
		return ianussync.Result{}, ErrRuntimeClosed
	}
	if rt.cfg.ReadOnly {
		return ianussync.Result{}, ErrReadOnlyJournal
	}
	resolved, err := rt.fillSyncRequest(req, false)
	if err != nil {
		return ianussync.Result{}, err
	}
	if err := rt.ensureAccountForSync(ctx, resolved); err != nil {
		return ianussync.Result{}, err
	}
	return ianussync.Sync(ctx, resolved)
}

func (rt *Runtime) ensureAccountForSync(ctx context.Context, req ianussync.Request) error {
	if rt.store == nil || req.AccountID == "" || !req.Provider.Valid() {
		return nil
	}
	acct, err := rt.store.GetAccount(ctx, req.AccountID)
	if err == nil {
		if acct.Provider != string(req.Provider) {
			return fmt.Errorf("%w: account %q belongs to provider %q, requested %q",
				ianussync.ErrInvalidInput, req.AccountID, acct.Provider, req.Provider)
		}
		if state.IsolationMode(acct.IsolationMode) != state.IsolationIsolated {
			return fmt.Errorf("%w: account %q uses isolation mode %s, sync requires isolated mode",
				ianussync.ErrInvalidInput, req.AccountID, state.IsolationMode(acct.IsolationMode))
		}
		destRoot := filepath.Join(req.HomeRoot, "engines", string(req.Provider), req.AccountID)
		canonDest, cErr := canonicalSyncPath(destRoot)
		if cErr != nil {
			return fmt.Errorf("%w: canonicalize sync destination %q: %v", ianussync.ErrInvalidInput, destRoot, cErr)
		}
		canonProfile, cErr := canonicalSyncPath(acct.ProfileDir)
		if cErr != nil {
			return fmt.Errorf("%w: canonicalize account profile_dir %q: %v", ianussync.ErrInvalidInput, acct.ProfileDir, cErr)
		}
		if canonDest != canonProfile {
			return fmt.Errorf("%w: account %q profile_dir %q does not match sync destination %q",
				ianussync.ErrInvalidInput, req.AccountID, canonProfile, canonDest)
		}
		return nil
	}
	if !errors.Is(err, journal.ErrNotFound) {
		return err
	}
	// Validate source and conflict preconditions strictly read-only before
	// auto-registering an account row to satisfy import_checkpoints FK.
	plan, pErr := ianussync.Preview(ctx, req)
	if pErr != nil {
		return pErr
	}
	if plan.Conflicts > 0 && !req.Force {
		return nil
	}
	needsCheckpoint := plan.ToCopy > 0 || plan.ToUpdate > 0
	if !needsCheckpoint {
		for _, it := range plan.Items {
			if it.Action == ianussync.ActionSkipUnchanged && it.Reason == ianussync.ReasonDestMatches {
				needsCheckpoint = true
				break
			}
		}
	}
	if !needsCheckpoint {
		return nil
	}
	_, err = rt.registerAccount(ctx, RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: req.AccountID,
			Provider:  req.Provider,
			Mode:      state.IsolationIsolated,
			AuthState: state.AuthUnknown,
		},
	})
	return err
}

func (rt *Runtime) fillSyncRequest(req ianussync.Request, readOnly bool) (ianussync.Request, error) {
	if req.HomeRoot == "" {
		req.HomeRoot = rt.cfg.HomeDir
	}
	if req.NativeDir == "" {
		defDir, err := DefaultNativeDir(req.Provider)
		if err != nil {
			return ianussync.Request{}, err
		}
		req.NativeDir = defDir
	}
	if req.Redactor == nil {
		req.Redactor = rt.redactor
	}
	if req.Checkpoints == nil && rt.store != nil {
		req.Checkpoints = &journalCheckpointAdapter{
			store:    rt.store,
			readOnly: readOnly,
		}
	}
	return req, nil
}

func canonicalSyncPath(raw string) (string, error) {
	if raw == "" {
		return "", errors.New("empty path")
	}
	abs, err := filepath.Abs(raw)
	if err != nil {
		return "", err
	}
	clean := filepath.Clean(abs)
	var tail []string
	cur := clean
	for {
		resolved, rErr := filepath.EvalSymlinks(cur)
		if rErr == nil {
			parts := make([]string, 0, len(tail)+1)
			parts = append(parts, resolved)
			for i := len(tail) - 1; i >= 0; i-- {
				parts = append(parts, tail[i])
			}
			return filepath.Clean(filepath.Join(parts...)), nil
		}
		if !errors.Is(rErr, os.ErrNotExist) {
			return "", rErr
		}
		if _, lErr := os.Lstat(cur); lErr == nil {
			return "", rErr
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return clean, nil
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
	}
}
