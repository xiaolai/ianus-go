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
	reg := dialect.NewRegistry(d1, d2, d3, nil)

	if got, ok := reg.Get(dialect.DialectCodexApp); !ok || got.Provider() != dialect.ProviderCodex {
		t.Fatalf("Get(codexapp) = (%v, %v), want codex", got, ok)
	}
	if got, ok := reg.ForProvider(dialect.ProviderAgy); !ok || got.ID() != dialect.DialectACP {
		t.Fatalf("ForProvider(agy) = (%v, %v), want acp-v1", got, ok)
	}
	if got, ok := reg.ForProvider(dialect.ProviderGrok); !ok || got.ID() != dialect.DialectACP {
		t.Fatalf("ForProvider(grok) = (%v, %v), want acp-v1", got, ok)
	}
	if _, ok := reg.ForProvider(dialect.ProviderClaude); ok {
		t.Fatal("expected claude lookup to miss")
	}
	if len(reg.List()) != 3 {
		t.Fatalf("len(List()) = %d, want 3", len(reg.List()))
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
