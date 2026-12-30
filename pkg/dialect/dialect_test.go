package dialect_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type stubDialect struct {
	id       dialect.DialectID
	provider dialect.Provider
}

func (s stubDialect) ID() dialect.DialectID              { return s.id }
func (s stubDialect) Provider() dialect.Provider         { return s.provider }
func (s stubDialect) ProtocolVersion() string            { return "1" }
func (s stubDialect) Capabilities() dialect.Capabilities { return dialect.Capabilities{} }
func (s stubDialect) BuildLaunchPlan(dialect.Profile, dialect.LaunchOptions) (dialect.LaunchPlan, error) {
	return dialect.LaunchPlan{}, nil
}
func (s stubDialect) Attach(context.Context, dialect.Transport, dialect.Callbacks, dialect.AttachOptions) (dialect.SessionClient, error) {
	return nil, dialect.ErrUnsupported
}

func TestRegistryLookup(t *testing.T) {
	d1 := stubDialect{id: dialect.DialectCodexApp, provider: dialect.ProviderCodex}
	d2 := stubDialect{id: dialect.DialectACP, provider: dialect.ProviderAgy}
	d3 := stubDialect{id: dialect.DialectACP, provider: dialect.ProviderGrok}
	d4 := stubDialect{id: dialect.DialectACP, provider: dialect.ProviderGemini}
	d5 := stubDialect{id: dialect.DialectClaudeStream, provider: dialect.ProviderClaude}
	d6 := stubDialect{id: dialect.DialectClaudeACP, provider: dialect.ProviderClaude}
	reg := dialect.NewRegistry(d1, d2, d3, d4, d5, d6, nil)

	if got, ok := reg.Get(dialect.DialectCodexApp); !ok || got.Provider() != dialect.ProviderCodex {
		t.Fatalf("Get(codexapp) = (%v, %v), want codex", got, ok)
	}
	if got, ok := reg.Get(dialect.DialectACP); !ok || got.Provider() != dialect.ProviderAgy {
		t.Fatalf("Get(acp-v1) = (%v, %v), want first-registered agy", got, ok)
	}
	if got, ok := reg.ForProvider(dialect.ProviderAgy); !ok || got.ID() != dialect.DialectACP {
		t.Fatalf("ForProvider(agy) = (%v, %v), want acp-v1", got, ok)
	}
	if got, ok := reg.ForProvider(dialect.ProviderGrok); !ok || got.ID() != dialect.DialectACP {
		t.Fatalf("ForProvider(grok) = (%v, %v), want acp-v1", got, ok)
	}
	if got, ok := reg.ForProvider(dialect.ProviderGemini); !ok || got.ID() != dialect.DialectACP {
		t.Fatalf("ForProvider(gemini) = (%v, %v), want acp-v1", got, ok)
	}
	if got, ok := reg.ForProvider(dialect.ProviderClaude); !ok || got.ID() != dialect.DialectClaudeStream {
		t.Fatalf("ForProvider(claude) = (%v, %v), want claudestream-v1 default", got, ok)
	}
	if got, ok := reg.ForProviderDialect(dialect.ProviderClaude, dialect.DialectClaudeACP); !ok || got.ID() != dialect.DialectClaudeACP {
		t.Fatalf("ForProviderDialect(claude, claude-acp-v1) = (%v, %v), want claude-acp-v1", got, ok)
	}
	if _, ok := reg.ForProviderDialect(dialect.ProviderClaude, dialect.DialectCodexApp); ok {
		t.Fatal("expected mismatched provider/dialect lookup to miss")
	}
	if len(reg.List()) != 6 {
		t.Fatalf("len(List()) = %d, want 6", len(reg.List()))
	}
}

func TestEmitterRedactsStaticAndDynamicSecrets(t *testing.T) {
	const customSecret = "op-secret-tok-987654321"
	red := activity.NewRedactor(customSecret)
	clk := state.NewFakeClock(time.Unix(1700000000, 0).UTC())

	var got []activity.Envelope
	var protErr error
	var protRaw json.RawMessage
	em := dialect.NewEmitter(dialect.ProviderClaude, dialect.DialectClaudeStream, dialect.Callbacks{
		Sink: dialect.EventSinkFunc(func(env activity.Envelope) {
			got = append(got, env)
		}),
		OnProtocolErr: func(err error, raw json.RawMessage) {
			protErr = err
			protRaw = raw
		},
	}, dialect.AttachOptions{
		ServerID:  "srv-1",
		AccountID: "acc-1",
		Redactor:  red,
		Clock:     clk,
	})

	raw := json.RawMessage(`{"token":"` + customSecret + `","hdr":"Bearer sk-abcdef0123456789abcdef"}`)
	em.RawFrame("s1", "t1", dialect.DirectionServerToClient, raw)
	em.ProtocolErr("s1", "t1", errors.New("drift "+customSecret), raw)

	if len(got) != 2 {
		t.Fatalf("got %d envelopes, want 2", len(got))
	}
	for i, env := range got {
		if !env.Redacted {
			t.Fatalf("env[%d] not marked redacted", i)
		}
		if strings.Contains(string(env.Raw), customSecret) || strings.Contains(string(env.Raw), "sk-abcdef") {
			t.Fatalf("env[%d] leaked secret in Raw: %s", i, string(env.Raw))
		}
		if strings.Contains(string(env.Payload), customSecret) {
			t.Fatalf("env[%d] leaked secret in Payload: %s", i, string(env.Payload))
		}
		if !env.TS.Equal(clk.Now()) {
			t.Fatalf("env[%d] ts = %v, want %v", i, env.TS, clk.Now())
		}
	}
	if protErr == nil || strings.Contains(string(protRaw), customSecret) {
		t.Fatalf("OnProtocolErr leaked secret: err=%v raw=%s", protErr, string(protRaw))
	}
}

func TestTypedErrorSentinelsAndAdapters(t *testing.T) {
	authErr := &dialect.AuthError{Provider: dialect.ProviderAgy, Code: -32000, Message: "Authentication required"}
	if !errors.Is(authErr, dialect.ErrAuthRequired) {
		t.Fatalf("expected AuthError to match ErrAuthRequired")
	}
	nfErr := &dialect.MethodNotFoundError{Provider: dialect.ProviderCodex, Method: "foo/bar", Code: -32600, Message: "unknown variant"}
	if !errors.Is(nfErr, dialect.ErrMethodNotFound) {
		t.Fatalf("expected MethodNotFoundError to match ErrMethodNotFound")
	}

	h := dialect.ApprovalHandlerFunc(func(_ context.Context, req dialect.ApprovalRequest) (dialect.ApprovalDecision, error) {
		return dialect.ApprovalDecision{Kind: dialect.ApprovalDeny, Reason: req.Kind}, nil
	})
	dec, err := h.HandleApproval(context.Background(), dialect.ApprovalRequest{Kind: "command_exec"})
	if err != nil || dec.Kind != dialect.ApprovalDeny || dec.Reason != "command_exec" {
		t.Fatalf("unexpected approval result: dec=%+v err=%v", dec, err)
	}
}

func TestSnakeCaseJSONTags(t *testing.T) {
	info := dialect.ServerInfo{
		Name:            "agy",
		Version:         "1.6.5",
		ProtocolVersion: "1",
		Capabilities: dialect.Capabilities{
			Resume:      true,
			Fork:        false,
			Approvals:   true,
			Interrupt:   true,
			Streaming:   true,
			Usage:       true,
			AuthMethods: []string{"oauth-personal"},
		},
		CodexHome:      "/tmp/codex",
		PlatformFamily: "unix",
		PlatformOS:     "macos",
		AuthMethods:    []string{"oauth-personal"},
		Meta:           json.RawMessage(`{"k":"v"}`),
	}
	b, err := json.Marshal(info)
	if err != nil {
		t.Fatalf("Marshal ServerInfo: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatalf("Unmarshal ServerInfo: %v", err)
	}
	for _, key := range []string{"name", "version", "protocol_version", "capabilities", "codex_home", "platform_family", "platform_os", "auth_methods", "meta"} {
		if _, ok := m[key]; !ok {
			t.Fatalf("ServerInfo JSON missing key %q: %s", key, b)
		}
	}
	capsMap, ok := m["capabilities"].(map[string]any)
	if !ok {
		t.Fatalf("capabilities is not an object: %s", b)
	}
	for _, key := range []string{"resume", "fork", "approvals", "interrupt", "streaming", "usage", "auth_methods"} {
		if _, ok := capsMap[key]; !ok {
			t.Fatalf("Capabilities JSON missing key %q: %s", key, b)
		}
	}

	res := dialect.TurnResult{
		Status:            "completed",
		Summary:           "ok",
		Error:             "none",
		StopReason:        "end_turn",
		Usage:             json.RawMessage(`{"total":1}`),
		PermissionDenials: json.RawMessage(`[]`),
	}
	rb, err := json.Marshal(res)
	if err != nil {
		t.Fatalf("Marshal TurnResult: %v", err)
	}
	var rm map[string]any
	if err := json.Unmarshal(rb, &rm); err != nil {
		t.Fatalf("Unmarshal TurnResult: %v", err)
	}
	for _, key := range []string{"status", "summary", "error", "stop_reason", "usage", "permission_denials"} {
		if _, ok := rm[key]; !ok {
			t.Fatalf("TurnResult JSON missing key %q: %s", key, rb)
		}
	}
}
