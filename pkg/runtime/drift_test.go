package runtime_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	goruntime "runtime"
	"strings"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/runtime"
)

var wireFixtureEmailRe = regexp.MustCompile(`[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}`)

func findWireFixturesDir() (string, bool) {
	candidates := []string{
		filepath.Join("..", "..", "tests", "conformance", "testdata", "wire"),
		filepath.Join("tests", "conformance", "testdata", "wire"),
	}
	if exe, err := os.Executable(); err == nil {
		exeDir := filepath.Dir(exe)
		candidates = append(candidates,
			filepath.Join(exeDir, "tests", "conformance", "testdata", "wire"),
			filepath.Join(exeDir, "..", "..", "tests", "conformance", "testdata", "wire"),
		)
	}
	for _, c := range candidates {
		abs, err := filepath.Abs(c)
		if err != nil {
			continue
		}
		if fi, err := os.Stat(abs); err == nil && fi.IsDir() {
			return abs, true
		}
	}
	return "", false
}

func insideRepoCheckout() bool {
	for _, p := range []string{filepath.Join("..", "..", "go.mod"), "go.mod"} {
		if fi, err := os.Stat(p); err == nil && !fi.IsDir() {
			return true
		}
	}
	return false
}

func wireFixturesDir(t *testing.T) string {
	t.Helper()
	if dir, ok := findWireFixturesDir(); ok {
		return dir
	}
	if !insideRepoCheckout() {
		t.Skip("wire fixtures directory not present in standalone test binary run")
	}
	dir, err := filepath.Abs(filepath.Join("..", "..", "tests", "conformance", "testdata", "wire"))
	if err != nil {
		t.Fatalf("resolve wire fixtures dir: %v", err)
	}
	return dir
}

func TestCheckWireGoldenFixturesMatchAndAreSanitized(t *testing.T) {
	fixDir := wireFixturesDir(t)
	specs := runtime.DefaultWireSpecs()
	versionsByBin := make(map[string]string, len(specs))
	redactor := activity.NewRedactor()

	for _, spec := range specs {
		versionsByBin[spec.Binary] = spec.ExpectedVersion
		data, err := os.ReadFile(filepath.Join(fixDir, spec.Target+".json")) //nolint:gosec // G304: repo golden testdata fixture
		if err != nil {
			t.Fatalf("missing golden fixture %s.json: %v", spec.Target, err)
		}
		if !json.Valid(data) {
			t.Fatalf("invalid JSON in golden fixture %s.json", spec.Target)
		}
		// Ensure golden fixtures carry zero emails, bearer headers, or API token prefixes.
		s := string(data)
		if wireFixtureEmailRe.MatchString(s) {
			t.Fatalf("fixture %s.json appears to contain an email address", spec.Target)
		}
		if strings.Contains(s, "Bearer ") || strings.Contains(s, "sk-") || strings.Contains(s, "ya29.") || strings.Contains(s, "ghp_") {
			t.Fatalf("fixture %s.json appears to contain secret token material", spec.Target)
		}
		// Check non-session_id content stays unchanged under redactor (claude init uses literal session_id).
		baseline := strings.ReplaceAll(strings.ReplaceAll(s, "\r", " "), "\n", " ")
		if spec.Target != "claudestream" && redactor.RedactText(s) != baseline {
			t.Fatalf("fixture %s.json triggered activity.Redactor canary", spec.Target)
		}
	}

	rep := runtime.CheckWire(context.Background(), runtime.WireCheckOptions{
		FixturesDir: fixDir,
		Runner: func(_ context.Context, binary string, _ []string) (string, string, error) {
			return binary + " " + versionsByBin[binary] + "\n", "", nil
		},
	})
	if !rep.ReadOnly || len(rep.Entries) != len(specs) {
		t.Fatalf("unexpected report header: readOnly=%v entries=%d want=%d", rep.ReadOnly, len(rep.Entries), len(specs))
	}
	for _, e := range rep.Entries {
		if e.Status != runtime.DriftOK {
			t.Fatalf("entry %s status=%s detail=%q missing=%v changed=%v", e.Target, e.Status, e.Detail, e.MissingFields, e.ChangedFields)
		}
	}
}

func TestCheckWireDetectsVersionSchemaDriftTimeoutAndRedacts(t *testing.T) {
	rep := runtime.CheckWire(context.Background(), runtime.WireCheckOptions{
		Targets: []string{"acp-agy", "acp-grok", "codexapp", "claudestream"},
		Timeout: 50 * time.Millisecond,
		ObservedPayloads: map[string]json.RawMessage{
			"acp-agy":      json.RawMessage(`{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":2,"agentCapabilities":{}}}`),
			"codexapp":     json.RawMessage(`not-json`),
			"claudestream": json.RawMessage(`{"type":"system","subtype":"init","session_id":"0","tools":[],"model":"m","permissionMode":"default","claude_code_version":"2.1.358"}`),
		},
		Runner: func(ctx context.Context, binary string, _ []string) (string, string, error) {
			switch binary {
			case "agy":
				return "agy 1.9.0\n", "", nil
			case "grok":
				<-ctx.Done()
				return "", "", ctx.Err()
			case "codex":
				return "", "fatal Bearer sk-1234567890abcdefghijklmnop", errors.New("exit 1")
			case "claude":
				return "2.1.358 (Claude Code)\n", "", nil
			default:
				return "", "", nil
			}
		},
	})

	byTarget := make(map[string]runtime.WireDriftEntry, len(rep.Entries))
	for _, e := range rep.Entries {
		byTarget[e.Target] = e
	}

	agy := byTarget["acp-agy"]
	if agy.Status != runtime.DriftDetected || agy.ObservedVersion != "1.9.0" || len(agy.MissingFields) == 0 || len(agy.ChangedFields) == 0 {
		t.Fatalf("unexpected agy drift entry: %+v", agy)
	}
	grok := byTarget["acp-grok"]
	if grok.Status != runtime.DriftError || !strings.Contains(grok.Detail, "timed out") {
		t.Fatalf("unexpected grok timeout entry: %+v", grok)
	}
	codex := byTarget["codexapp"]
	if codex.Status != runtime.DriftError || strings.Contains(codex.Detail, "sk-1234567890") {
		t.Fatalf("unexpected codex error/redaction entry: %+v", codex)
	}
	claude := byTarget["claudestream"]
	if claude.Status != runtime.DriftOK || claude.ObservedVersion != "2.1.358" {
		t.Fatalf("unexpected claude entry: %+v", claude)
	}
}

func TestCheckWireUnavailableAndReadOnly(t *testing.T) {
	home := t.TempDir()
	rep := runtime.CheckWire(context.Background(), runtime.WireCheckOptions{
		Targets: []string{"codexapp"},
		BinaryOverrides: map[string]string{
			"codexapp": filepath.Join(home, "does-not-exist-codex"),
		},
	})
	if len(rep.Entries) != 1 || rep.Entries[0].Status != runtime.DriftUnavailable {
		t.Fatalf("expected unavailable entry, got %+v", rep.Entries)
	}
	if _, err := os.Stat(filepath.Join(home, "runtime.db")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("CheckWire unexpectedly created runtime.db: %v", err)
	}
}

func TestCheckWireVersionInputJSONRPCInitialize(t *testing.T) {
	tmp := t.TempDir()
	var script, body string
	if goruntime.GOOS == "windows" {
		script = filepath.Join(tmp, "fake-claude-acp.cmd")
		body = "@echo off\r\n" +
			`findstr /L /C:"\"method\":\"initialize\"" >nul` + "\r\n" +
			"if errorlevel 1 exit /b 2\r\n" +
			`echo {"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true},"agentInfo":{"name":"@zed-industries/claude-agent-acp","title":"Claude Agent","version":"0.23.1"},"authMethods":[]}}` + "\r\n"
	} else {
		script = filepath.Join(tmp, "fake-claude-acp")
		body = `#!/bin/sh
IFS= read -r line || exit 1
case "$line" in
  *'"method":"initialize"'*)
    printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true},"agentInfo":{"name":"@zed-industries/claude-agent-acp","title":"Claude Agent","version":"0.23.1"},"authMethods":[]}}'
    ;;
  *)
    exit 2
    ;;
esac
`
	}
	if err := os.WriteFile(script, []byte(body), 0o700); err != nil { //nolint:gosec // G306: test helper executable
		t.Fatalf("write fake script: %v", err)
	}
	fixDir, ok := findWireFixturesDir()
	if !ok {
		if insideRepoCheckout() {
			t.Fatalf("missing wire fixtures directory inside repo checkout")
		}
		t.Log("wire fixtures directory absent in standalone test binary run; verifying VersionInput only")
	}
	rep := runtime.CheckWire(context.Background(), runtime.WireCheckOptions{
		Targets:         []string{"claude-acp"},
		FixturesDir:     fixDir,
		BinaryOverrides: map[string]string{"claude-acp": script},
	})
	if len(rep.Entries) != 1 {
		t.Fatalf("expected 1 entry, got %d", len(rep.Entries))
	}
	e := rep.Entries[0]
	if e.Status != runtime.DriftOK || e.ObservedVersion != "0.23.1" {
		t.Fatalf("expected DriftOK 0.23.1 via VersionInput, got %+v", e)
	}
}
