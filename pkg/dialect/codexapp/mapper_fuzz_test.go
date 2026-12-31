package codexapp

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/rpc"
)

func FuzzCodexAppMapper(f *testing.F) {
	f.Add("turn/started", `{"threadId":"thr-1","turn":{"id":"t1","status":"inProgress"}}`)
	f.Add("turn/completed", `{"threadId":"thr-1","turn":{"id":"t1","status":"completed"}}`)
	f.Add("item/agentMessage/delta", `{"threadId":"thr-1","turnId":"t1","delta":"hi"}`)
	f.Add("item/started", `{"threadId":"thr-1","turnId":"t1","item":{"type":"commandExecution"}}`)
	f.Add("account/updated", `{"email":"fuzz-email@example.com","token":"fuzz-codex-secret"}`)
	f.Add("turn/started", `{bad json "email":"fuzz-email@example.com"`)
	f.Add("", ``)

	f.Fuzz(func(t *testing.T, method, params string) {
		const canary = "fuzz-codex-canary"
		red := activity.NewRedactor(canary)
		var envs []activity.Envelope
		var protRaw json.RawMessage
		c := &Client{
			emitter: dialect.NewEmitter(dialect.ProviderCodex, dialect.DialectCodexApp, dialect.Callbacks{
				Sink: dialect.EventSinkFunc(func(env activity.Envelope) {
					envs = append(envs, env)
				}),
				OnProtocolErr: func(_ error, raw json.RawMessage) {
					protRaw = raw
				},
			}, dialect.AttachOptions{Redactor: red}),
			sessions:        map[string]string{"thr-1": "s-1"},
			activeTurns:     map[string]*pendingTurn{},
			lastCompleted:   map[string]string{},
			abandonedNative: map[string]map[string]struct{}{},
			taintedThreads:  map[string]bool{},
		}

		raw := json.RawMessage(params)
		c.handleNotification(rpc.IncomingNotification{
			Method: method,
			Params: raw,
			Raw:    raw,
		})
		var scrubber accountFrameScrubber
		scrubbed := scrubber.scrub(rpc.ServerToClient, raw)
		if json.Valid(raw) && !json.Valid(scrubbed) {
			t.Fatalf("accountFrameScrubber broke JSON validity:\n in=%s\n out=%s", raw, scrubbed)
		}
		diag := dialect.ScrubEmailFields(raw)
		if json.Valid(raw) && !json.Valid(diag) {
			t.Fatalf("ScrubEmailFields broke JSON validity:\n in=%s\n out=%s", raw, diag)
		}
		_ = mapTurnStatus(method)
		_ = hasItemContent(itemEnvelope{Text: &params, Content: raw})

		for _, env := range envs {
			if !env.Redacted {
				t.Fatalf("emitted envelope not redacted: %+v", env)
			}
			if strings.ContainsAny(string(env.Kind), "\r\n\x00\x7f") {
				t.Fatalf("control char in Kind: %q", env.Kind)
			}
			if strings.Contains(string(env.Raw), canary) || strings.Contains(string(env.Payload), canary) {
				t.Fatalf("canary leaked in envelope: raw=%s payload=%s", env.Raw, env.Payload)
			}
		}
		if strings.Contains(string(protRaw), canary) {
			t.Fatalf("canary leaked in ProtocolErr raw: %s", protRaw)
		}
	})
}
