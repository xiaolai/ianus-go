package account_test

import (
	"context"
	"errors"
	"testing"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/journal"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func TestLogoutQuarantineGenerationAndOwnership(t *testing.T) {
	ctx := context.Background()
	st, adapter := openTestStore(t)
	redactor := activity.NewRedactor()
	mgr := account.NewManager(account.Config{HomeRoot: t.TempDir(), GOOS: "darwin"}, adapter, redactor)

	digest := account.IdentityDigest(account.ProviderClaude, "alice@example.com")
	token := "opaque_claude_secret_for_logout_test" //nolint:gosec // G101: synthetic test canary
	if err := mgr.RegisterBackendEnv("claude-1", account.BackendEnv{
		Ref:       "ref-1",
		BaseURL:   "https://api.deepseek.com/anthropic",
		AuthToken: token,
	}); err != nil {
		t.Fatalf("RegisterBackendEnv: %v", err)
	}
	acct, err := mgr.Register(ctx, account.RegisterRequest{
		AccountID:      "claude-1",
		Provider:       account.ProviderClaude,
		Mode:           state.IsolationIsolated,
		AuthState:      state.AuthLoggedIn,
		IdentityDigest: digest,
		BackendEnvRef:  "ref-1",
	})
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	if _, err := mgr.VerifyOwnership(ctx, acct.AccountID, acct.Generation, digest); err != nil {
		t.Fatalf("VerifyOwnership valid: %v", err)
	}
	if _, err := mgr.VerifyOwnership(ctx, acct.AccountID, acct.Generation, "wrong"); !errors.Is(err, account.ErrIdentityMismatch) {
		t.Fatalf("expected ErrIdentityMismatch, got %v", err)
	}
	if _, err := mgr.VerifyOwnership(ctx, acct.AccountID, 0, digest); !errors.Is(err, state.ErrGenerationMismatch) {
		t.Fatalf("expected ErrGenerationMismatch for gen 0, got %v", err)
	}

	// Create active server + session so logout fences it atomically.
	err = st.WithTx(ctx, func(tx *journal.Tx) error {
		if _, err := tx.UpsertServer(ctx, journal.ServerRecord{
			ServerID:       "srv-1",
			Dialect:        "claudestream-v1",
			Provider:       "claude",
			AccountID:      acct.AccountID,
			IsolationScope: "isolated:" + acct.AccountID,
			State:          journal.ServerReady,
		}); err != nil {
			return err
		}
		_, err := tx.CreateSession(ctx, journal.SessionRecord{
			SessionID:         "sess-1",
			ServerID:          "srv-1",
			AccountID:         acct.AccountID,
			Provider:          "claude",
			Dialect:           "claudestream-v1",
			AccountGeneration: acct.Generation,
			IsolationMode:     journal.IsolationIsolated,
			CWD:               "/tmp",
			State:             journal.SessionActive,
		})
		return err
	})
	if err != nil {
		t.Fatalf("seed server/session: %v", err)
	}

	loggedOut, fenced, err := mgr.Logout(ctx, acct.AccountID)
	if err != nil {
		t.Fatalf("logout: %v", err)
	}
	if loggedOut.Generation != acct.Generation+1 || loggedOut.AuthState != state.AuthLoggedOut || fenced != 1 {
		t.Fatalf("logout result = %+v fenced=%d", loggedOut, fenced)
	}
	// Stale generation fails closed.
	if _, err := mgr.Resolve(ctx, acct.AccountID, acct.Generation); !errors.Is(err, state.ErrGenerationMismatch) {
		t.Fatalf("expected ErrGenerationMismatch on stale gen, got %v", err)
	}
	// Redactor keeps scrubbing trailing secret after logout.
	if got := redactor.RedactText("tok=" + token); got != "tok="+activity.RedactedPlaceholder {
		t.Fatalf("secret stopped redacting after logout: %q", got)
	}

	// Re-login clears auth failure, AND clears BackendEnv so old token is not re-injected.
	if _, err := adapter.UpdateAuthState(ctx, acct.AccountID, state.AuthLoggedIn, digest); err != nil {
		t.Fatalf("re-login: %v", err)
	}
	rp, err := mgr.Resolve(ctx, acct.AccountID, loggedOut.Generation)
	if err != nil {
		t.Fatalf("resolve after re-login: %v", err)
	}
	if _, hasOld := envToMap(rp.Env)["ANTHROPIC_AUTH_TOKEN"]; hasOld {
		t.Fatalf("stale BackendEnv token re-injected after logout")
	}

	// Quarantine is sticky even if auth_state is updated to AuthLoggedIn.
	qAcct, _, err := mgr.Quarantine(ctx, acct.AccountID, "suspect-leak")
	if err != nil {
		t.Fatalf("quarantine: %v", err)
	}
	if !qAcct.Quarantined || qAcct.Generation != loggedOut.Generation+1 {
		t.Fatalf("unexpected quarantined account: %+v", qAcct)
	}
	if _, err := adapter.UpdateAuthState(ctx, acct.AccountID, state.AuthLoggedIn, digest); err != nil {
		t.Fatalf("attempt relogin while quarantined: %v", err)
	}
	if _, err := mgr.Resolve(ctx, acct.AccountID, qAcct.Generation); !errors.Is(err, state.ErrAccountQuarantined) {
		t.Fatalf("expected ErrAccountQuarantined, got %v", err)
	}
}
