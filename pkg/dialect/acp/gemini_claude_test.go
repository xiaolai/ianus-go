package acp_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/internal/testserver"
	"github.com/xiaolai/ianus-go/internal/testutil"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/dialect/acp"
	"github.com/xiaolai/ianus-go/pkg/state"
)

type writeCloserAdapter struct{ io.Writer }

func (writeCloserAdapter) Close() error { return nil }

type readCloserAdapter struct{ io.Reader }

func (readCloserAdapter) Close() error { return nil }

func TestGeminiBuildLaunchPlanAndCapabilities(t *testing.T) {
	d := acp.NewGemini()
	if d.ID() != dialect.DialectACP || d.Provider() != dialect.ProviderGemini || d.ProtocolVersion() != "1" {
		t.Fatalf("unexpected gemini dialect identity: id=%s provider=%s ver=%s", d.ID(), d.Provider(), d.ProtocolVersion())
	}
	caps := d.Capabilities()
	if !caps.Resume || !caps.Approvals || !caps.Interrupt || !caps.Streaming || caps.Fork {
		t.Fatalf("unexpected gemini capabilities: %+v", caps)
	}

	if _, err := d.BuildLaunchPlan(dialect.Profile{
		Provider: dialect.ProviderGemini,
		Mode:     state.IsolationIsolated,
	}, dialect.LaunchOptions{}); !errors.Is(err, dialect.ErrInvalidLaunchConfig) {
		t.Fatalf("expected ErrInvalidLaunchConfig when GEMINI_CLI_HOME/HOME missing, got %v", err)
	}

	plan, err := d.BuildLaunchPlan(dialect.Profile{
		Provider:   dialect.ProviderGemini,
		Mode:       state.IsolationIsolated,
		VendorHome: "/tmp/p/gemini_home",
		HomeDir:    "/tmp/p/home",
		Env:        []string{"GEMINI_CLI_HOME=/tmp/p/gemini_home", "HOME=/tmp/p/home"},
	}, dialect.LaunchOptions{CWD: "/tmp/work"})
	if err != nil {
		t.Fatalf("gemini BuildLaunchPlan: %v", err)
	}
	if plan.Binary != "gemini" {
		t.Fatalf("Binary = %q, want gemini", plan.Binary)
	}
	if !slices.Equal(plan.Args, []string{"--acp"}) {
		t.Fatalf("Args = %v, want [--acp]", plan.Args)
	}
	if plan.Dir != "/tmp/work" {
		t.Fatalf("Dir = %q, want /tmp/work", plan.Dir)
	}
	if !slices.Contains(plan.Env, "GEMINI_CLI_HOME=/tmp/p/gemini_home") {
		t.Fatalf("Env missing GEMINI_CLI_HOME: %v", plan.Env)
	}

	// Native mode works without GEMINI_CLI_HOME and respects BinaryPath/ExtraFlags.
	nPlan, err := d.BuildLaunchPlan(dialect.Profile{
		Provider: dialect.ProviderGemini,
		Mode:     state.IsolationNative,
	}, dialect.LaunchOptions{BinaryPath: "/opt/bin/gemini-custom", ExtraFlags: []string{"--debug"}})
	if err != nil {
		t.Fatalf("gemini native BuildLaunchPlan: %v", err)
	}
	if nPlan.Binary != "/opt/bin/gemini-custom" || !slices.Equal(nPlan.Args, []string{"--acp", "--debug"}) {
		t.Fatalf("unexpected native plan: %+v", nPlan)
	}
}

func TestGeminiACPWithTestServer(t *testing.T) {
	env := testutil.HermeticEnv(t)
	srv, err := testserver.Start(testserver.ScenarioEchoACP, env.ChildEnv())
	if err != nil {
		t.Fatalf("start testserver: %v", err)
	}

	rec := &sinkRecorder{}
	sc, err := acp.NewGemini().Attach(context.Background(), dialect.Transport{
		ReadCloser:  readCloserAdapter{srv.Stdout()},
		WriteCloser: writeCloserAdapter{srv.Stdin()},
	}, dialect.Callbacks{Sink: rec}, dialect.AttachOptions{ServerID: "srv-gem", AccountID: "gem-1"})
	if err != nil {
		_ = srv.Close(500 * time.Millisecond)
		t.Fatalf("Attach: %v", err)
	}
	// Close sc before returning, AFTER srv.Close tears down the child pipes so readLoop observes EOF.
	defer func() { _ = sc.Close() }()
	defer func() { _ = srv.Close(500 * time.Millisecond) }()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	info, err := sc.Initialize(ctx)
	if err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if info.Name != "gemini" || info.ProtocolVersion != "1" {
		t.Fatalf("unexpected info: %+v", info)
	}
	nativeID, err := sc.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s-gem-1", CWD: "/tmp"})
	if err != nil || nativeID != "sess-test-1" {
		t.Fatalf("StartSession: nativeID=%q err=%v", nativeID, err)
	}
	envs := rec.snapshot()
	if len(envs) == 0 || envs[0].Provider != "gemini" || envs[0].Dialect != string(dialect.DialectACP) {
		t.Fatalf("expected gemini/acp-v1 activity envelopes, got %+v", envs)
	}
}

func TestClaudeACPDialectReusesACPAndStampsDialectID(t *testing.T) {
	d := acp.NewClaudeACPDialect()
	if d.ID() != dialect.DialectClaudeACP || d.Provider() != dialect.ProviderClaude || d.ProtocolVersion() != "1" {
		t.Fatalf("unexpected claude-acp dialect: id=%s provider=%s ver=%s", d.ID(), d.Provider(), d.ProtocolVersion())
	}

	if _, err := d.BuildLaunchPlan(dialect.Profile{
		Provider: dialect.ProviderClaude,
		Mode:     state.IsolationIsolated,
	}, dialect.LaunchOptions{}); !errors.Is(err, dialect.ErrInvalidLaunchConfig) {
		t.Fatalf("expected ErrInvalidLaunchConfig when CLAUDE_CONFIG_DIR/HOME missing, got %v", err)
	}

	plan, err := d.BuildLaunchPlan(dialect.Profile{
		Provider:   dialect.ProviderClaude,
		Mode:       state.IsolationIsolated,
		VendorHome: "/tmp/c/claude_config",
		HomeDir:    "/tmp/c/home",
		Env:        []string{"CLAUDE_CONFIG_DIR=/tmp/c/claude_config", "HOME=/tmp/c/home"},
	}, dialect.LaunchOptions{BinaryPath: "/usr/local/bin/claude-agent-acp", CWD: "/tmp/cw"})
	if err != nil {
		t.Fatalf("claude-acp BuildLaunchPlan: %v", err)
	}
	if plan.Binary != "/usr/local/bin/claude-agent-acp" || plan.Dir != "/tmp/cw" {
		t.Fatalf("unexpected launch plan: %+v", plan)
	}

	pp := newPipePair()
	defer pp.closePeer()
	rec := &sinkRecorder{}
	sc, err := d.Attach(context.Background(), pp.client, dialect.Callbacks{Sink: rec}, dialect.AttachOptions{
		ServerID: "srv-ca", AccountID: "ca-1",
	})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer func() { _ = sc.Close() }()

	go func() {
		scan := bufio.NewScanner(pp.peerR)
		for scan.Scan() {
			var msg struct {
				ID     int64  `json:"id"`
				Method string `json:"method"`
			}
			_ = json.Unmarshal(scan.Bytes(), &msg)
			switch msg.Method {
			case "initialize":
				_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","id":%d,"result":{"protocolVersion":1,"agentInfo":{"name":"claude-agent-acp","version":"0.1.0"},"agentCapabilities":{"loadSession":true,"sessionCapabilities":{"fork":{}}}}}`+"\n", msg.ID)
			case "session/new":
				_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","id":%d,"result":{"sessionId":"ca-ns-1"}}`+"\n", msg.ID)
			case "session/prompt":
				_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"ca-ns-1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"claude-acp-ok"}}}}`+"\n")
				_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","id":%d,"result":{"stopReason":"end_turn"}}`+"\n", msg.ID)
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	info, err := sc.Initialize(ctx)
	if err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if !info.Capabilities.Fork || !info.Capabilities.Resume {
		t.Fatalf("expected claude-acp capabilities from initialize, got %+v", info.Capabilities)
	}
	nid, err := sc.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s-ca", CWD: "/tmp"})
	if err != nil || nid != "ca-ns-1" {
		t.Fatalf("StartSession: nid=%q err=%v", nid, err)
	}
	res, err := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-ca", NativeID: nid, TurnID: "t-ca", Prompt: "hi"})
	if err != nil || res.Summary != "claude-acp-ok" {
		t.Fatalf("StartTurn: res=%+v err=%v", res, err)
	}

	var sawDelta bool
	for _, e := range rec.snapshot() {
		if e.Dialect != string(dialect.DialectClaudeACP) || e.Provider != string(dialect.ProviderClaude) {
			t.Fatalf("envelope stamped wrong dialect/provider: %+v", e)
		}
		if e.Kind == activity.KindMessageDelta {
			sawDelta = true
		}
	}
	if !sawDelta {
		t.Fatal("expected KindMessageDelta over claude-acp-v1")
	}
}

func TestMiseShimEnvPreservedInIsolatedLaunchPlans(t *testing.T) {
	tmp := t.TempDir()
	miseData := filepath.Join(tmp, "mise")
	shimsDir := filepath.Join(miseData, "shims")
	if err := os.MkdirAll(shimsDir, 0o700); err != nil {
		t.Fatalf("mkdir shims: %v", err)
	}
	fakeMise := filepath.Join(tmp, "mise-bin")
	if err := os.WriteFile(fakeMise, []byte("#!/bin/sh\nexit 0\n"), 0o700); err != nil { //nolint:gosec // G306: test helper executable
		t.Fatalf("write fake mise: %v", err)
	}
	gemShim := filepath.Join(shimsDir, "gemini")
	if err := os.Symlink(fakeMise, gemShim); err != nil {
		t.Fatalf("symlink gemini shim: %v", err)
	}
	claudeShim := filepath.Join(shimsDir, "claude-agent-acp")
	if err := os.Symlink(fakeMise, claudeShim); err != nil {
		t.Fatalf("symlink claude-agent-acp shim: %v", err)
	}

	t.Setenv("MISE_DATA_DIR", "")
	t.Setenv("MISE_CONFIG_DIR", filepath.Join(tmp, "host-mise-cfg"))
	t.Setenv("MISE_STATE_DIR", filepath.Join(tmp, "host-mise-state"))
	t.Setenv("MISE_CACHE_DIR", filepath.Join(tmp, "host-mise-cache"))

	gemPlan, err := acp.NewGemini().BuildLaunchPlan(dialect.Profile{
		Provider:   dialect.ProviderGemini,
		Mode:       state.IsolationIsolated,
		VendorHome: filepath.Join(tmp, "gem_home"),
		HomeDir:    filepath.Join(tmp, "iso_home"),
		Env:        []string{"HOME=" + filepath.Join(tmp, "iso_home"), "GEMINI_CLI_HOME=" + filepath.Join(tmp, "gem_home")},
	}, dialect.LaunchOptions{BinaryPath: gemShim})
	if err != nil {
		t.Fatalf("gemini BuildLaunchPlan: %v", err)
	}
	if !slices.Contains(gemPlan.Env, "MISE_DATA_DIR="+miseData) ||
		!slices.Contains(gemPlan.Env, "MISE_CONFIG_DIR="+filepath.Join(tmp, "host-mise-cfg")) ||
		!slices.Contains(gemPlan.Env, "MISE_STATE_DIR="+filepath.Join(tmp, "host-mise-state")) {
		t.Fatalf("gemini isolated plan missing MISE_* env preservation: %v", gemPlan.Env)
	}

	claudePlan, err := acp.NewClaudeACPDialect().BuildLaunchPlan(dialect.Profile{
		Provider:   dialect.ProviderClaude,
		Mode:       state.IsolationIsolated,
		VendorHome: filepath.Join(tmp, "claude_cfg"),
		HomeDir:    filepath.Join(tmp, "iso_home"),
		Env:        []string{"HOME=" + filepath.Join(tmp, "iso_home"), "CLAUDE_CONFIG_DIR=" + filepath.Join(tmp, "claude_cfg"), "PATH=" + shimsDir + ":/usr/bin"},
	}, dialect.LaunchOptions{})
	if err != nil {
		t.Fatalf("claude-acp BuildLaunchPlan: %v", err)
	}
	if !slices.Contains(claudePlan.Env, "MISE_DATA_DIR="+miseData) {
		t.Fatalf("claude-acp isolated plan missing MISE_DATA_DIR via PATH lookup: %v", claudePlan.Env)
	}
	if claudePlan.Binary != "claude-agent-acp" || len(claudePlan.Args) != 0 {
		t.Fatalf("unexpected claude-acp plan binary/args: %+v", claudePlan)
	}
}
