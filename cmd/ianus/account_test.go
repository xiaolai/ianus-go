package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/journal"
	"github.com/xiaolai/ianus-go/pkg/quota"
	"github.com/xiaolai/ianus-go/pkg/runtime"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func TestAccountListEmptyHomeCreatesNoDB(t *testing.T) {
	emptyHome := t.TempDir()
	dbPath := filepath.Join(emptyHome, "runtime.db")

	var stdout, stderr bytes.Buffer
	if err := runCLI([]string{"account", "list", "--home", emptyHome}, &stdout, &stderr); err != nil {
		t.Fatalf("account list text err=%v stderr=%q", err, stderr.String())
	}
	if !strings.Contains(stdout.String(), "ACCOUNT") || !strings.Contains(stdout.String(), "QUARANTINED") {
		t.Fatalf("unexpected empty account list table: %q", stdout.String())
	}
	if _, err := os.Stat(dbPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("account list created runtime.db: %v", err)
	}

	stdout.Reset()
	stderr.Reset()
	if err := runCLI([]string{"account", "list", "--home", emptyHome, "--json"}, &stdout, &stderr); err != nil {
		t.Fatalf("account list json err=%v stderr=%q", err, stderr.String())
	}
	if strings.TrimSpace(stdout.String()) != "[]" {
		t.Fatalf("expected [], got %q", stdout.String())
	}
	if _, err := os.Stat(dbPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("account list --json created runtime.db: %v", err)
	}
}

func TestAccountLifecycleRegisterListLogoutQuarantine(t *testing.T) {
	ctx := context.Background()
	home := t.TempDir()

	var stdout, stderr bytes.Buffer
	if err := runCLI([]string{
		"account", "register", "--home", home,
		"--id", "test-iso", "--provider", "agy", "--mode", "isolated", "--json",
	}, &stdout, &stderr); err != nil {
		t.Fatalf("register err=%v stderr=%q", err, stderr.String())
	}
	if !strings.Contains(stdout.String(), `"mode":"isolated"`) || !strings.Contains(stdout.String(), `"auth_state":"unknown"`) {
		t.Fatalf("expected string enums in register JSON, got %s", stdout.String())
	}

	// Seed a probe row to prove logout atomically deletes account_probes.
	st, err := journal.Open(filepath.Join(home, "runtime.db"), journal.Options{})
	if err != nil {
		t.Fatalf("journal.Open: %v", err)
	}
	remBP := int64(8000)
	if _, _, err := st.UpsertAccountProbe(ctx, journal.AccountProbeRecord{
		AccountID:    "test-iso",
		Scope:        "account",
		ScopeKey:     "",
		Generation:   1,
		Source:       "cli_json",
		Availability: "observed",
		ObservedAt:   100,
		FetchedAt:    100,
		TTLNS:        300_000_000_000,
		HasSnapshot:  true,
		WindowStatus: journal.WindowAvailable,
		RemainingBP:  &remBP,
		WindowsJSON:  []byte("[]"),
	}, nil, nil); err != nil {
		_ = st.Close()
		t.Fatalf("UpsertAccountProbe: %v", err)
	}
	_ = st.Close()

	// List text and JSON.
	stdout.Reset()
	stderr.Reset()
	if err := runCLI([]string{"account", "list", "--home", home, "--provider", "agy", "--json"}, &stdout, &stderr); err != nil {
		t.Fatalf("list err=%v stderr=%q", err, stderr.String())
	}
	var accts []account.Account
	if err := json.Unmarshal(stdout.Bytes(), &accts); err != nil {
		t.Fatalf("decode list JSON: %v (%s)", err, stdout.String())
	}
	if len(accts) != 1 || accts[0].AccountID != "test-iso" || accts[0].Mode != state.IsolationIsolated {
		t.Fatalf("unexpected accounts: %+v", accts)
	}

	// Logout bumps generation and deletes account_probes.
	stdout.Reset()
	stderr.Reset()
	if err := runCLI([]string{"account", "logout", "--home", home, "--id", "test-iso", "--json"}, &stdout, &stderr); err != nil {
		t.Fatalf("logout err=%v stderr=%q", err, stderr.String())
	}
	var logoutOut struct {
		Account        account.Account `json:"account"`
		FencedSessions int             `json:"fenced_sessions"`
	}
	if err := json.Unmarshal(stdout.Bytes(), &logoutOut); err != nil {
		t.Fatalf("decode logout JSON: %v (%s)", err, stdout.String())
	}
	if logoutOut.Account.Generation != 2 || logoutOut.Account.AuthState != state.AuthLoggedOut {
		t.Fatalf("unexpected logout account: %+v", logoutOut.Account)
	}
	if !strings.Contains(stdout.String(), `"auth_state":"logged_out"`) {
		t.Fatalf("expected string auth_state logged_out: %s", stdout.String())
	}

	st2, err := journal.OpenReadOnly(filepath.Join(home, "runtime.db"), journal.Options{})
	if err != nil {
		t.Fatalf("OpenReadOnly: %v", err)
	}
	probes, err := st2.ListAccountProbes(ctx, "test-iso")
	_ = st2.Close()
	if err != nil || len(probes) != 0 {
		t.Fatalf("expected account_probes cleared on logout, got probes=%+v err=%v", probes, err)
	}

	// Quarantine bumps generation again and sets quarantined=true.
	stdout.Reset()
	stderr.Reset()
	if err := runCLI([]string{"account", "quarantine", "--home", home, "--id", "test-iso", "--reason", "manual-check"}, &stdout, &stderr); err != nil {
		t.Fatalf("quarantine err=%v stderr=%q", err, stderr.String())
	}
	if !strings.Contains(stdout.String(), "gen=3") || !strings.Contains(stdout.String(), "quarantined=true") {
		t.Fatalf("unexpected quarantine output: %q", stdout.String())
	}

	// Invalid account commands exit 2 with stderr output.
	for _, bad := range [][]string{
		{"account"},
		{"account", "bogus"},
		{"account", "register", "--provider", "agy"},
		{"account", "register", "--id", "x", "--provider", "bogus"},
		{"account", "register", "--id", "x", "--provider", "agy", "--mode", "vm"},
		{"account", "list", "--provider", "bogus"},
		{"account", "logout"},
		{"account", "quarantine"},
	} {
		stdout.Reset()
		stderr.Reset()
		err := runCLI(bad, &stdout, &stderr)
		var ec *exitCodeError
		if !errors.As(err, &ec) || ec.code != 2 {
			t.Fatalf("args %v expected exitCodeError(2), got %v", bad, err)
		}
		if stdout.Len() != 0 {
			t.Fatalf("args %v unexpectedly wrote to stdout: %q", bad, stdout.String())
		}
		if len(bad) == 1 || (len(bad) == 2 && bad[1] == "bogus") {
			if stderr.Len() == 0 {
				t.Fatalf("args %v expected usage on stderr", bad)
			}
		}
	}
}

func TestParseFlagsWritesHelpToStdoutAndErrorsToStderr(t *testing.T) {
	var stdout, stderr bytes.Buffer
	err := runCLI([]string{"probe", "--no-such-flag"}, &stdout, &stderr)
	var ec *exitCodeError
	if !errors.As(err, &ec) || ec.code != 2 {
		t.Fatalf("expected exitCodeError(2), got %v", err)
	}
	if stdout.Len() != 0 {
		t.Fatalf("parse error wrote to stdout: %q", stdout.String())
	}
	if !strings.Contains(stderr.String(), "no-such-flag") {
		t.Fatalf("expected flag error in stderr, got %q", stderr.String())
	}

	stdout.Reset()
	stderr.Reset()
	if err := runCLI([]string{"account", "register", "--help"}, &stdout, &stderr); err != nil {
		t.Fatalf("help returned err=%v", err)
	}
	if !strings.Contains(stdout.String(), "Usage of account register") {
		t.Fatalf("expected usage on stdout, got %q", stdout.String())
	}
	if stderr.Len() != 0 {
		t.Fatalf("help unexpectedly wrote to stderr: %q", stderr.String())
	}
}

func TestProbeGravitasLoopbackAndValidation(t *testing.T) {
	ctx := context.Background()
	const secretTok = "gravitas-secret-token-xyz"
	var gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		if r.URL.Path != "/api/accounts/agy" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"activeAccountId": "slot-1",
			"accounts": [{
				"id": "slot-1",
				"email": "private.slot@example.com",
				"tier": "pro",
				"status": "active",
				"freshness": "fresh",
				"checkedAt": "2026-12-30T04:00:00Z",
				"groups": [{
					"name": "Gemini",
					"slug": "gemini",
					"buckets": [{"id": "5h", "name": "5h", "remaining_pct": 88.5}]
				}]
			}]
		}`))
	}))
	defer srv.Close()

	tokFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokFile, []byte(secretTok+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	home := t.TempDir()
	var stdout, stderr bytes.Buffer
	err := cmdProbeWithRunner(ctx, []string{
		"--home", home, "--cached", "--gravitas",
		"--gravitas-url", srv.URL,
		"--gravitas-token-file", tokFile,
		"--json",
	}, cliFakeRunner{fn: func(_ context.Context, _ quota.RunSpec) (quota.RunResult, error) {
		return quota.RunResult{}, errors.New("runner must not be called")
	}}, &stdout, &stderr)
	if err != nil {
		t.Fatalf("gravitas probe err=%v stderr=%q", err, stderr.String())
	}
	if gotAuth != "Bearer "+secretTok {
		t.Fatalf("Authorization = %q, want Bearer token", gotAuth)
	}
	raw := stdout.String()
	if strings.Contains(raw, "private.slot@example.com") || strings.Contains(raw, secretTok) {
		t.Fatalf("PII/token leaked in Gravitas output: %s", raw)
	}
	var obs []quota.Observation
	if err := json.Unmarshal(stdout.Bytes(), &obs); err != nil {
		t.Fatalf("decode gravitas JSON: %v (%s)", err, raw)
	}
	if len(obs) != 1 || obs[0].AccountID != "slot-1" || obs[0].Source != quota.SourcePluginHTTP || obs[0].TTLSeconds != 300 {
		t.Fatalf("unexpected gravitas obs: %+v", obs)
	}
	if obs[0].AccountStatus == nil || len(obs[0].AccountStatus.IdentityDigest) != 64 {
		t.Fatalf("expected hashed identity digest, got %+v", obs[0].AccountStatus)
	}

	// Table mode displays Gravitas slot cleanly.
	stdout.Reset()
	stderr.Reset()
	if err := cmdProbeWithRunner(ctx, []string{
		"--home", home, "--cached", "--gravitas",
		"--gravitas-url", srv.URL,
		"--gravitas-token-file", tokFile,
	}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("gravitas table err=%v", err)
	}
	if !strings.Contains(stdout.String(), "slot-1") || !strings.Contains(stdout.String(), "plugin_http") || !strings.Contains(stdout.String(), "88.5%") {
		t.Fatalf("unexpected gravitas table:\n%s", stdout.String())
	}

	// Missing explicit token file -> honest error observation (exit 0 without --strict, exit 1 with --strict).
	missingTok := filepath.Join(t.TempDir(), "missing-token")
	stdout.Reset()
	stderr.Reset()
	if err := cmdProbeWithRunner(ctx, []string{
		"--home", home, "--cached", "--gravitas",
		"--gravitas-url", srv.URL,
		"--gravitas-token-file", missingTok,
		"--json",
	}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("missing token non-strict err=%v", err)
	}
	var errObs []quota.Observation
	if err := json.Unmarshal(stdout.Bytes(), &errObs); err != nil {
		t.Fatalf("decode error obs JSON: %v (%s)", err, stdout.String())
	}
	if len(errObs) != 1 || errObs[0].AccountID != "gravitas" || errObs[0].Availability != quota.AvailabilityError {
		t.Fatalf("expected honest gravitas error obs, got %+v", errObs)
	}

	stdout.Reset()
	stderr.Reset()
	err = cmdProbeWithRunner(ctx, []string{
		"--home", home, "--cached", "--gravitas",
		"--gravitas-url", srv.URL,
		"--gravitas-token-file", missingTok,
		"--strict",
	}, nil, &stdout, &stderr)
	var ec *exitCodeError
	if !errors.As(err, &ec) || ec.code != 1 {
		t.Fatalf("missing token strict expected exitCodeError(1), got %v", err)
	}

	// Non-loopback URLs must be rejected fail-closed with exit code 2.
	for _, badURL := range []string{
		"https://example.com:8787",
		"http://localhost:8787",
		"http://10.0.0.1:8787",
		"ftp://127.0.0.1:8787",
	} {
		stdout.Reset()
		stderr.Reset()
		err := cmdProbeWithRunner(ctx, []string{"--gravitas", "--gravitas-url", badURL}, nil, &stdout, &stderr)
		if !errors.As(err, &ec) || ec.code != 2 {
			t.Fatalf("badURL %q expected exitCodeError(2), got %v", badURL, err)
		}
	}

	// Unreachable loopback daemon produces honest error observation and exits 1 under --strict.
	deadSrv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	deadURL := deadSrv.URL
	deadSrv.Close()
	stdout.Reset()
	stderr.Reset()
	err = cmdProbeWithRunner(ctx, []string{
		"--home", home, "--cached", "--gravitas",
		"--gravitas-url", deadURL,
		"--timeout", "1s",
		"--strict", "--json",
	}, nil, &stdout, &stderr)
	if !errors.As(err, &ec) || ec.code != 1 {
		t.Fatalf("unreachable daemon strict expected exitCodeError(1), got %v", err)
	}
	if !strings.Contains(stdout.String(), `"account_id":"gravitas"`) || !strings.Contains(stdout.String(), `"availability":"error"`) {
		t.Fatalf("expected honest unreachable gravitas obs, got %s", stdout.String())
	}

	for _, badArgs := range [][]string{
		{"--gravitas", "--account", "acct-1"},
		{"--gravitas", "--mode", "isolated"},
		{"--gravitas", "--provider", "codex"},
	} {
		stdout.Reset()
		stderr.Reset()
		err := cmdProbeWithRunner(ctx, badArgs, nil, &stdout, &stderr)
		if !errors.As(err, &ec) || ec.code != 2 {
			t.Fatalf("badArgs %v expected exitCodeError(2), got %v", badArgs, err)
		}
	}

	// Keep runtime import used for version sanity.
	if runtime.Version != "1.0.0" {
		t.Fatalf("runtime.Version = %q, want 1.0.0", runtime.Version)
	}
}
