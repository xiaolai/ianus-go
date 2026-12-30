package acp

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/rpc"
)

func FuzzACPMapper(f *testing.F) {
	f.Add("session/update", `{"sessionId":"s1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"hello"}}}`)
	f.Add("session/update", `{"sessionId":"s1","update":{"sessionUpdate":"tool_call_update","status":"completed"}}`)
	f.Add("session/update", `{"sessionId":"s1","update":{"sessionUpdate":"usage_update","total":10}}`)
	f.Add("session/update", `{"sessionId":"s1","update":"bad"}`)
	f.Add("session/update", `{"email":"leak@example.com","token":"fuzz-secret-canary"}`)
	f.Add("unknown/method", `{bad json`)
	f.Add("", ``)

	f.Fuzz(func(t *testing.T, method, params string) {
		const secret = "fuzz-secret-canary"
		red := activity.NewRedactor(secret)
		var envs []activity.Envelope
		var protRaw json.RawMessage
		c := &Client{
			provider:  dialect.ProviderAgy,
			dialectID: dialect.DialectACP,
			emitter: dialect.NewEmitter(dialect.ProviderAgy, dialect.DialectACP, dialect.Callbacks{
				Sink: dialect.EventSinkFunc(func(env activity.Envelope) {
					envs = append(envs, env)
				}),
				OnProtocolErr: func(_ error, raw json.RawMessage) {
					protRaw = raw
				},
			}, dialect.AttachOptions{Redactor: red}),
			sessions:      map[string]string{"s1": "logical-1"},
			activePrompts: map[string]*activePrompt{},
		}

		raw := json.RawMessage(params)
		c.handleNotification(rpc.IncomingNotification{
			Method: method,
			Params: raw,
			Raw:    raw,
		})
		_ = extractChunkText(raw)
		_ = mapStopReason(method)
		var initResp InitializeResponse
		if json.Unmarshal(raw, &initResp) == nil {
			_ = initResp.normalizedCapabilities()
		}
		_ = selectPermissionOutcome([]PermissionOption{{OptionID: "o1", Kind: "allow_once"}}, dialect.ApprovalDecision{Kind: dialect.ApprovalAllowOnce, OptionID: method})

		for _, env := range envs {
			if !env.Redacted {
				t.Fatalf("emitted envelope not redacted: %+v", env)
			}
			if strings.ContainsAny(string(env.Kind), "\r\n\x00\x7f") {
				t.Fatalf("control char in Kind: %q", env.Kind)
			}
			if strings.Contains(string(env.Raw), secret) || strings.Contains(string(env.Payload), secret) {
				t.Fatalf("secret leaked in envelope: raw=%s payload=%s", env.Raw, env.Payload)
			}
		}
		if strings.Contains(string(protRaw), secret) {
			t.Fatalf("secret leaked in ProtocolErr raw: %s", protRaw)
		}
	})
}
