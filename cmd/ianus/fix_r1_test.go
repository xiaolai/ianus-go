package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xiaolai/ianus-go/pkg/quota"
	"github.com/xiaolai/ianus-go/pkg/runtime"
	_ "modernc.org/sqlite"
)

func seedV1DB(t *testing.T, home string) string {
	t.Helper()
	dbPath := filepath.Join(home, "runtime.db")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open v1: %v", err)
	}
	stmts := []string{
		`CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at INTEGER NOT NULL)`,
		`CREATE TABLE accounts (account_id TEXT PRIMARY KEY, provider TEXT NOT NULL, isolation_mode INTEGER NOT NULL, profile_dir TEXT NOT NULL, generation INTEGER NOT NULL DEFAULT 1, auth_state INTEGER NOT NULL, identity_digest TEXT NOT NULL DEFAULT '', quarantined INTEGER NOT NULL DEFAULT 0, quarantine_note TEXT NOT NULL DEFAULT '', backend_env_ref TEXT NOT NULL DEFAULT '', created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL)`,
		`CREATE TABLE leases (lease_id TEXT PRIMARY KEY, server_id TEXT NOT NULL, turn_id TEXT, pid INTEGER NOT NULL, pgid INTEGER NOT NULL, os_start_time INTEGER NOT NULL, lock_key TEXT NOT NULL, status TEXT NOT NULL, acquired_at INTEGER NOT NULL, released_at INTEGER)`,
		`CREATE TABLE activities (seq INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER NOT NULL, server_id TEXT NOT NULL DEFAULT '', session_id TEXT NOT NULL DEFAULT '', turn_id TEXT NOT NULL DEFAULT '', account_id TEXT NOT NULL DEFAULT '', provider TEXT NOT NULL DEFAULT '', dialect TEXT NOT NULL DEFAULT '', level INTEGER NOT NULL, kind TEXT NOT NULL, payload_json BLOB, raw_json BLOB, redacted INTEGER NOT NULL)`,
		`INSERT INTO schema_migrations(version, applied_at) VALUES (1, 100)`,
		`INSERT INTO accounts(account_id, provider, isolation_mode, profile_dir, generation, auth_state, created_at, updated_at) VALUES ('v1-acct', 'claude', 0, '/tmp/v1-claude', 1, 1, 100, 100)`,
		`PRAGMA user_version = 1`,
	}
	for _, stmt := range stmts {
		if _, err := db.ExecContext(context.Background(), stmt); err != nil {
			t.Fatalf("exec %q: %v", stmt, err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close v1 db: %v", err)
	}
	return dbPath
}

func assertDBUserVersion(t *testing.T, dbPath string, want int) {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+filepath.ToSlash(dbPath)+"?mode=ro")
	if err != nil {
		t.Fatalf("open ro: %v", err)
	}
	defer func() { _ = db.Close() }()
	var got int
	if err := db.QueryRowContext(context.Background(), `PRAGMA user_version`).Scan(&got); err != nil {
		t.Fatalf("read user_version: %v", err)
	}
	if got != want {
		t.Fatalf("user_version = %d, want %d", got, want)
	}
	var cnt int
	if err := db.QueryRowContext(context.Background(), `SELECT count(*) FROM sqlite_master WHERE type='table' AND name='account_probes'`).Scan(&cnt); err != nil {
		t.Fatalf("check account_probes: %v", err)
	}
	if want < 2 && cnt != 0 {
		t.Fatalf("v%d DB unexpectedly contains account_probes table", want)
	}
}

func TestR1EmptyHomeNeverCreatesDB(t *testing.T) {
	ctx := context.Background()
	emptyHome := t.TempDir()
	dbPath := filepath.Join(emptyHome, "runtime.db")
	noCallRunner := cliFakeRunner{fn: func(_ context.Context, _ quota.RunSpec) (quota.RunResult, error) {
		return quota.RunResult{}, errors.New("runner must not be called")
	}}

	// probe --cached --account X -> error, no runtime.db created.
	var out, errBuf bytes.Buffer
	err := cmdProbeWithRunner(ctx, []string{"--home", emptyHome, "--cached", "--account", "missing-acct"}, noCallRunner, &out, &errBuf)
	if err == nil || !strings.Contains(err.Error(), `account "missing-acct" not found`) {
		t.Fatalf("cached missing account err = %v", err)
	}
	if _, statErr := os.Stat(dbPath); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("probe --cached --account created runtime.db: %v", statErr)
	}

	// probe --no-persist --account X -> error, no runtime.db created.
	out.Reset()
	errBuf.Reset()
	err = cmdProbeWithRunner(ctx, []string{"--home", emptyHome, "--no-persist", "--account", "missing-acct"}, noCallRunner, &out, &errBuf)
	if err == nil || !strings.Contains(err.Error(), `account "missing-acct" not found`) {
		t.Fatalf("no-persist missing account err = %v", err)
	}
	if _, statErr := os.Stat(dbPath); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("probe --no-persist --account created runtime.db: %v", statErr)
	}

	// probe --cached -> [] exit 0, no runtime.db created.
	out.Reset()
	errBuf.Reset()
	if err := cmdProbeWithRunner(ctx, []string{"--home", emptyHome, "--cached", "--json"}, noCallRunner, &out, &errBuf); err != nil {
		t.Fatalf("probe --cached empty err = %v", err)
	}
	if strings.TrimSpace(out.String()) != "[]" {
		t.Fatalf("probe --cached empty stdout = %q, want []", out.String())
	}
	if _, statErr := os.Stat(dbPath); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("probe --cached created runtime.db: %v", statErr)
	}

	// doctor --home <empty> --json -> last_seq=0, accounts=[], active_leases=[], no runtime.db created.
	out.Reset()
	errBuf.Reset()
	if err := runCLI([]string{"doctor", "--home", emptyHome, "--json"}, &out, &errBuf); err != nil {
		t.Fatalf("doctor empty err = %v", err)
	}
	var doc runtime.DoctorReport
	if err := json.Unmarshal(out.Bytes(), &doc); err != nil {
		t.Fatalf("decode doctor JSON: %v (%s)", err, out.String())
	}
	if doc.LastSeq != 0 || doc.Accounts == nil || len(doc.Accounts) != 0 || doc.ActiveLeases == nil || len(doc.ActiveLeases) != 0 {
		t.Fatalf("unexpected empty doctor report: %+v", doc)
	}
	if _, ok := doc.Binaries["codex"]; !ok {
		t.Fatalf("doctor binaries missing codex key: %+v", doc.Binaries)
	}
	if _, statErr := os.Stat(dbPath); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("doctor created runtime.db: %v", statErr)
	}
}

func TestR1V1DBStaysUnmigratedAcrossDoctorCachedAndNoPersist(t *testing.T) {
	ctx := context.Background()
	home := t.TempDir()
	dbPath := seedV1DB(t, home)

	var out, errBuf bytes.Buffer
	if err := runCLI([]string{"doctor", "--home", home, "--json"}, &out, &errBuf); err != nil {
		t.Fatalf("doctor v1 err = %v", err)
	}
	var doc runtime.DoctorReport
	if err := json.Unmarshal(out.Bytes(), &doc); err != nil {
		t.Fatalf("decode doctor v1 JSON: %v", err)
	}
	if len(doc.Accounts) != 1 || doc.Accounts[0].AccountID != "v1-acct" {
		t.Fatalf("doctor v1 accounts = %+v", doc.Accounts)
	}
	assertDBUserVersion(t, dbPath, 1)

	runner := cliFakeRunner{fn: func(_ context.Context, _ quota.RunSpec) (quota.RunResult, error) {
		return quota.RunResult{ExitCode: 1, Stdout: []byte(`{"loggedIn":false,"authMethod":"none"}`)}, nil
	}}

	out.Reset()
	errBuf.Reset()
	if err := cmdProbeWithRunner(ctx, []string{"--home", home, "--cached", "--json"}, runner, &out, &errBuf); err != nil {
		t.Fatalf("probe --cached v1 err = %v", err)
	}
	if strings.TrimSpace(out.String()) != "[]" {
		t.Fatalf("probe --cached v1 stdout = %q, want []", out.String())
	}
	assertDBUserVersion(t, dbPath, 1)

	out.Reset()
	errBuf.Reset()
	if err := cmdProbeWithRunner(ctx, []string{"--home", home, "--cached", "--account", "v1-acct", "--json"}, runner, &out, &errBuf); err != nil {
		t.Fatalf("probe --cached --account v1 err = %v", err)
	}
	if strings.TrimSpace(out.String()) != "[]" {
		t.Fatalf("probe --cached --account v1 stdout = %q, want []", out.String())
	}
	assertDBUserVersion(t, dbPath, 1)

	out.Reset()
	errBuf.Reset()
	if err := cmdProbeWithRunner(ctx, []string{"--home", home, "--no-persist", "--account", "v1-acct", "--json"}, runner, &out, &errBuf); err != nil {
		t.Fatalf("probe --no-persist --account v1 err = %v", err)
	}
	var obs []quota.Observation
	if err := json.Unmarshal(out.Bytes(), &obs); err != nil {
		t.Fatalf("decode no-persist v1 obs: %v (%s)", err, out.String())
	}
	if len(obs) != 1 || obs[0].AccountID != "v1-acct" {
		t.Fatalf("unexpected no-persist v1 obs: %+v", obs)
	}
	assertDBUserVersion(t, dbPath, 1)
}

func TestR1EphemeralNativeUsesCanonicalAgyLockPath(t *testing.T) {
	home := t.TempDir()
	wantLock := filepath.Join(home, "locks", "agy-auth.lock")
	var sawLock bool
	runner := cliFakeRunner{fn: func(_ context.Context, _ quota.RunSpec) (quota.RunResult, error) {
		if _, err := os.Stat(wantLock); err == nil {
			sawLock = true
		}
		return quota.RunResult{ExitCode: 1, Stderr: []byte("Error: not signed in")}, nil
	}}

	var out, errBuf bytes.Buffer
	if err := cmdProbeWithRunner(context.Background(), []string{"--home", home, "--mode", "native", "--provider", "agy", "--no-persist", "--json"}, runner, &out, &errBuf); err != nil {
		t.Fatalf("ephemeral native agy probe err = %v", err)
	}
	if !sawLock {
		t.Fatalf("expected canonical lock file %s during ephemeral native agy probe", wantLock)
	}
	if _, err := os.Stat(filepath.Join(home, "runtime.db")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("ephemeral native probe unexpectedly created runtime.db: %v", err)
	}
}
