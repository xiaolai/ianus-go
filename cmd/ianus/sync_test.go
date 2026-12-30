package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xiaolai/ianus-go/pkg/runtime"
	ianussync "github.com/xiaolai/ianus-go/pkg/sync"
)

func TestCmdSyncHelpDocumentsSessionIDCaveat(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if err := runCLI([]string{"sync", "--help"}, &stdout, &stderr); err != nil {
		t.Fatalf("sync --help failed: %v stderr=%q", err, stderr.String())
	}
	if !strings.Contains(stdout.String(), "session_id") {
		t.Fatalf("sync --help missing session_id caveat: %q", stdout.String())
	}
}

func TestCmdSyncPreviewRealIdempotentConflictForceAndRejections(t *testing.T) {
	base := t.TempDir()
	home := filepath.Join(base, "home")
	dbPath := filepath.Join(base, "custom", "sync.db")
	native := filepath.Join(base, "native-codex")
	if err := os.MkdirAll(native, 0o700); err != nil {
		t.Fatalf("mkdir native: %v", err)
	}
	if err := os.WriteFile(filepath.Join(native, "AGENTS.md"), []byte("# Hello\n"), 0o600); err != nil {
		t.Fatalf("write AGENTS.md: %v", err)
	}
	if err := os.WriteFile(filepath.Join(native, "config.json"), []byte(`{"session_id":"123"}`), 0o600); err != nil {
		t.Fatalf("write config.json: %v", err)
	}
	if err := os.WriteFile(filepath.Join(native, "settings.json"), []byte(`{"token":"sk-1234567890abcdefghijklmnop"}`), 0o600); err != nil {
		t.Fatalf("write settings.json: %v", err)
	}

	// 1. Preview without DB must NOT create DB or destination files.
	var out, errBuf bytes.Buffer
	err := runCLI([]string{
		"sync", "--preview", "--provider", "codex", "--account", "acct-1",
		"--native-dir", native, "--home", home, "--db", dbPath, "--json",
	}, &out, &errBuf)
	if err != nil {
		t.Fatalf("sync --preview failed: %v stderr=%q", err, errBuf.String())
	}
	var plan ianussync.Plan
	if err := json.Unmarshal(out.Bytes(), &plan); err != nil {
		t.Fatalf("decode preview JSON: %v raw=%q", err, out.String())
	}
	if plan.ToCopy != 2 || plan.Denied != 1 {
		t.Fatalf("unexpected preview plan: %+v", plan)
	}
	if _, statErr := os.Stat(dbPath); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("sync --preview created DB %q: %v", dbPath, statErr)
	}
	if _, statErr := os.Stat(home); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("sync --preview created home %q: %v", home, statErr)
	}

	// 2. Real sync copies AGENTS.md + harmless config.json and denies the secret canary.
	out.Reset()
	errBuf.Reset()
	err = runCLI([]string{
		"sync", "--provider", "codex", "--account", "acct-1",
		"--native-dir", native, "--home", home, "--db", dbPath, "--json",
	}, &out, &errBuf)
	if err != nil {
		t.Fatalf("sync failed: %v stderr=%q", err, errBuf.String())
	}
	var res ianussync.Result
	if err := json.Unmarshal(out.Bytes(), &res); err != nil {
		t.Fatalf("decode sync JSON: %v raw=%q", err, out.String())
	}
	if res.Copied != 2 || res.Denied != 1 {
		t.Fatalf("unexpected sync result: %+v", res)
	}
	if _, statErr := os.Stat(dbPath); statErr != nil {
		t.Fatalf("expected DB created at %q: %v", dbPath, statErr)
	}

	// 3. Re-run is idempotent.
	out.Reset()
	errBuf.Reset()
	err = runCLI([]string{
		"sync", "--provider", "codex", "--account", "acct-1",
		"--native-dir", native, "--home", home, "--db", dbPath,
	}, &out, &errBuf)
	if err != nil {
		t.Fatalf("idempotent sync failed: %v stderr=%q", err, errBuf.String())
	}
	if !strings.Contains(out.String(), "copied=0 updated=0 skipped=2 denied=1") {
		t.Fatalf("unexpected idempotent output: %q", out.String())
	}

	// 4. Local modification causes conflict and non-zero exit without --force.
	destAgents := filepath.Join(res.DestRoot, "AGENTS.md")
	if err := os.WriteFile(destAgents, []byte("# Changed\n"), 0o600); err != nil {
		t.Fatalf("modify dest: %v", err)
	}
	out.Reset()
	errBuf.Reset()
	err = runCLI([]string{
		"sync", "--provider", "codex", "--account", "acct-1",
		"--native-dir", native, "--home", home, "--db", dbPath, "--json",
	}, &out, &errBuf)
	var ec *exitCodeError
	if !errors.As(err, &ec) || ec.code != 1 || !errors.Is(err, ianussync.ErrConflict) {
		t.Fatalf("expected exitCode=1 ErrConflict, got err=%v", err)
	}
	var cRes ianussync.Result
	if jErr := json.Unmarshal(out.Bytes(), &cRes); jErr != nil || cRes.Conflicts != 1 {
		t.Fatalf("expected conflicts=1 JSON on conflict exit, got raw=%q err=%v", out.String(), jErr)
	}

	// 5. Preview with existing DB stays read-only (does not overwrite dest).
	out.Reset()
	errBuf.Reset()
	err = runCLI([]string{
		"sync", "--preview", "--provider", "codex", "--account", "acct-1",
		"--native-dir", native, "--home", home, "--db", dbPath,
	}, &out, &errBuf)
	if err != nil {
		t.Fatalf("preview with existing DB failed: %v", err)
	}
	if !strings.Contains(out.String(), "conflicts=1") {
		t.Fatalf("expected conflicts=1 in preview table, got %q", out.String())
	}

	// 6. --force overwrites conflict and exits 0.
	out.Reset()
	errBuf.Reset()
	err = runCLI([]string{
		"sync", "--force", "--provider", "codex", "--account", "acct-1",
		"--native-dir", native, "--home", home, "--db", dbPath, "--json",
	}, &out, &errBuf)
	if err != nil {
		t.Fatalf("forced sync failed: %v", err)
	}
	if got, rErr := os.ReadFile(destAgents); rErr != nil || string(got) != "# Hello\n" { //nolint:gosec // G304: test temp dir path
		t.Fatalf("forced dest content = %q err=%v", string(got), rErr)
	}

	// 7. Symlink native-dir is refused.
	linkDir := filepath.Join(base, "native-link")
	if err := os.Symlink(native, linkDir); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	out.Reset()
	errBuf.Reset()
	err = runCLI([]string{
		"sync", "--preview", "--provider", "codex", "--account", "acct-1",
		"--native-dir", linkDir, "--home", home, "--db", dbPath,
	}, &out, &errBuf)
	if !errors.Is(err, ianussync.ErrSymlinkRefused) {
		t.Fatalf("expected ErrSymlinkRefused, got %v", err)
	}
}

func TestCmdDoctorCheckWireJSONAndTableNoDB(t *testing.T) {
	home := filepath.Join(t.TempDir(), "fresh-home")
	t.Setenv("PATH", t.TempDir()) // deterministic fast check: zero binaries found, zero hangs

	var out, errBuf bytes.Buffer
	if err := runCLI([]string{"doctor", "--check-wire", "--home", home, "--json"}, &out, &errBuf); err != nil {
		t.Fatalf("doctor --check-wire --json failed: %v stderr=%q", err, errBuf.String())
	}
	var rep runtime.DriftReport
	if err := json.Unmarshal(out.Bytes(), &rep); err != nil {
		t.Fatalf("decode DriftReport: %v raw=%q", err, out.String())
	}
	if !rep.ReadOnly || len(rep.Entries) != 6 {
		t.Fatalf("unexpected DriftReport: %+v", rep)
	}
	for _, e := range rep.Entries {
		if e.Status != runtime.DriftUnavailable {
			t.Fatalf("expected unavailable with empty PATH, got %+v", e)
		}
	}
	if _, err := os.Stat(home); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("doctor --check-wire created home dir %q: %v", home, err)
	}

	out.Reset()
	errBuf.Reset()
	if err := runCLI([]string{"doctor", "--check-wire", "--home", home}, &out, &errBuf); err != nil {
		t.Fatalf("doctor --check-wire table failed: %v stderr=%q", err, errBuf.String())
	}
	for _, needle := range []string{"TARGET", "codexapp", "acp-agy", "acp-grok", "acp-gemini", "claudestream", "claude-acp"} {
		if !strings.Contains(out.String(), needle) {
			t.Fatalf("table output missing %q: %q", needle, out.String())
		}
	}
}
