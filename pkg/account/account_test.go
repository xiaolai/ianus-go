package account_test

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/journal"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type journalAdapter struct {
	store *journal.Store
}

func openTestStore(t *testing.T) (*journal.Store, *journalAdapter) {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "ianus.db")
	st, err := journal.Open(dbPath, journal.Options{
		Clock: state.NewFakeClock(time.Date(2026, 12, 30, 1, 0, 0, 0, time.UTC)),
	})
	if err != nil {
		t.Fatalf("open journal: %v", err)
	}
	t.Cleanup(func() {
		if err := st.Close(); err != nil {
			t.Errorf("close journal: %v", err)
		}
	})
	return st, &journalAdapter{store: st}
}

func (a *journalAdapter) RegisterAccountTx(
	ctx context.Context,
	req account.RegisterRequest,
	checkOverlap func(existingDirs []string) error,
) (account.Account, error) {
	rec, err := a.store.RegisterAccountTx(ctx, journal.AccountRecord{
		AccountID:      req.AccountID,
		Provider:       string(req.Provider),
		IsolationMode:  uint8(req.Mode),
		ProfileDir:     req.ProfileDir,
		AuthState:      uint8(req.AuthState),
		IdentityDigest: req.IdentityDigest,
		BackendEnvRef:  req.BackendEnvRef,
	}, checkOverlap)
	if err != nil {
		return account.Account{}, err
	}
	return fromJournalAccount(rec), nil
}

func (a *journalAdapter) GetAccount(ctx context.Context, accountID string) (account.Account, error) {
	rec, err := a.store.GetAccount(ctx, accountID)
	if err != nil {
		return account.Account{}, err
	}
	return fromJournalAccount(rec), nil
}

func (a *journalAdapter) ListAccounts(ctx context.Context, provider account.Provider) ([]account.Account, error) {
	recs, err := a.store.ListAccounts(ctx, string(provider))
	if err != nil {
		return nil, err
	}
	out := make([]account.Account, len(recs))
	for i, r := range recs {
		out[i] = fromJournalAccount(r)
	}
	return out, nil
}

func (a *journalAdapter) UpdateAuthState(ctx context.Context, accountID string, auth state.AuthState, identityDigest string) (account.Account, error) {
	rec, err := a.store.UpdateAuthState(ctx, accountID, 0, uint8(auth), identityDigest)
	if err != nil {
		return account.Account{}, err
	}
	return fromJournalAccount(rec), nil
}

func (a *journalAdapter) LogoutAtomic(ctx context.Context, accountID string) (account.Account, int, error) {
	rec, fenced, err := a.store.LogoutAccountAtomic(ctx, accountID, 0)
	if err != nil {
		return account.Account{}, 0, err
	}
	return fromJournalAccount(rec), fenced, nil
}

func (a *journalAdapter) QuarantineAtomic(ctx context.Context, accountID string, note string) (account.Account, int, error) {
	rec, fenced, err := a.store.QuarantineAccountAtomic(ctx, accountID, 0, note)
	if err != nil {
		return account.Account{}, 0, err
	}
	return fromJournalAccount(rec), fenced, nil
}

func (a *journalAdapter) HasActiveNativeSlot(ctx context.Context, provider account.Provider, excludeAccountID string) (bool, error) {
	return a.store.HasActiveNativeSlot(ctx, string(provider), excludeAccountID)
}

func fromJournalAccount(r journal.AccountRecord) account.Account {
	return account.Account{
		AccountID:      r.AccountID,
		Provider:       account.Provider(r.Provider),
		Mode:           state.IsolationMode(r.IsolationMode),
		ProfileDir:     r.ProfileDir,
		Generation:     r.Generation,
		AuthState:      state.AuthState(r.AuthState),
		IdentityDigest: r.IdentityDigest,
		Quarantined:    r.Quarantined,
		BackendEnvRef:  r.BackendEnvRef,
	}
}

func envToMap(env []string) map[string]string {
	out := make(map[string]string, len(env))
	for _, entry := range env {
		k, v, ok := strings.Cut(entry, "=")
		if ok {
			out[k] = v
		}
	}
	return out
}
