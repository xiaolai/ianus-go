package codexapp_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/dialect/codexapp"
)

func TestProbeChatGPTWithModels(t *testing.T) {
	pp := newPipePair()
	defer pp.closePeer()

	var mu sync.Mutex
	var methods []string
	var sawRefreshFalse bool

	go func() {
		sc := bufio.NewScanner(pp.peerR)
		for sc.Scan() {
			var req struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
				Params json.RawMessage `json:"params"`
			}
			if err := json.Unmarshal(sc.Bytes(), &req); err != nil {
				return
			}
			mu.Lock()
			methods = append(methods, req.Method)
			mu.Unlock()

			var respObj any
			switch req.Method {
			case "account/read":
				var p struct {
					RefreshToken *bool `json:"refreshToken"`
				}
				if err := json.Unmarshal(req.Params, &p); err == nil && p.RefreshToken != nil && !*p.RefreshToken {
					mu.Lock()
					sawRefreshFalse = true
					mu.Unlock()
				}
				respObj = map[string]any{
					"account": map[string]any{
						"type":     "chatgpt",
						"email":    "caesar@example.com",
						"planType": "pro",
					},
					"requiresOpenaiAuth": true,
				}
			case "account/rateLimits/read":
				respObj = map[string]any{
					"rateLimits": map[string]any{
						"primary": map[string]any{
							"usedPercent":        25,
							"windowDurationMins": 300,
							"resetsAt":           1800000000,
						},
					},
				}
			case "model/list":
				var p struct {
					Cursor string `json:"cursor"`
				}
				_ = json.Unmarshal(req.Params, &p)
				switch p.Cursor {
				case "":
					respObj = map[string]any{
						"data":       []map[string]any{{"id": "gpt-5.4", "isDefault": true}},
						"nextCursor": "c-2",
					}
				case "c-2":
					respObj = map[string]any{
						"data":       []map[string]any{{"id": "gpt-5.4-mini"}},
						"nextCursor": nil,
					}
				}
			}
			b, _ := json.Marshal(map[string]any{"id": req.ID, "result": respObj})
			_, _ = fmt.Fprintf(pp.peerW, "%s\n", b)
		}
	}()

	sc, err := codexapp.New().Attach(context.Background(), pp.client, dialect.Callbacks{}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	client := sc.(*codexapp.Client)
	defer func() { _ = client.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	res, err := client.Probe(ctx, true)
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}

	mu.Lock()
	gotMethods := slices.Clone(methods)
	refreshOK := sawRefreshFalse
	mu.Unlock()

	if !refreshOK {
		t.Fatal("account/read did not send refreshToken: false")
	}
	wantMethods := []string{"account/read", "account/rateLimits/read", "model/list", "model/list"}
	if !slices.Equal(gotMethods, wantMethods) {
		t.Fatalf("RPC sequence = %v, want %v", gotMethods, wantMethods)
	}
	if !bytes.Contains(res.AccountRaw, []byte(`"chatgpt"`)) {
		t.Fatalf("AccountRaw = %s, missing chatgpt", res.AccountRaw)
	}
	if !bytes.Contains(res.RateLimitsRaw, []byte(`"usedPercent":25`)) {
		t.Fatalf("RateLimitsRaw = %s, missing usedPercent", res.RateLimitsRaw)
	}

	var merged struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(res.ModelsRaw, &merged); err != nil {
		t.Fatalf("Unmarshal ModelsRaw (%s): %v", res.ModelsRaw, err)
	}
	if len(merged.Data) != 2 || merged.Data[0].ID != "gpt-5.4" || merged.Data[1].ID != "gpt-5.4-mini" {
		t.Fatalf("merged models = %+v, want [gpt-5.4 gpt-5.4-mini]", merged.Data)
	}
}

func TestProbeAPIKeySkipsRateLimitsAndMaxPagesGuard(t *testing.T) {
	pp := newPipePair()
	defer pp.closePeer()

	var rateLimitCalls atomic.Int32
	var modelCalls atomic.Int32

	go func() {
		sc := bufio.NewScanner(pp.peerR)
		for sc.Scan() {
			var req struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
			}
			if err := json.Unmarshal(sc.Bytes(), &req); err != nil {
				return
			}
			var respObj any
			switch req.Method {
			case "account/read":
				respObj = map[string]any{
					"account": map[string]any{"type": "apiKey"},
				}
			case "account/rateLimits/read":
				rateLimitCalls.Add(1)
				respObj = map[string]any{}
			case "model/list":
				n := modelCalls.Add(1)
				respObj = map[string]any{
					"data":       []map[string]any{{"id": fmt.Sprintf("m-%d", n)}},
					"nextCursor": fmt.Sprintf("cursor-%d", n),
				}
			}
			b, _ := json.Marshal(map[string]any{"id": req.ID, "result": respObj})
			_, _ = fmt.Fprintf(pp.peerW, "%s\n", b)
		}
	}()

	sc, err := codexapp.New().Attach(context.Background(), pp.client, dialect.Callbacks{}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	client := sc.(*codexapp.Client)
	defer func() { _ = client.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	res, err := client.Probe(ctx, true)
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	if rateLimitCalls.Load() != 0 {
		t.Fatalf("account/rateLimits/read called %d times for apiKey account, want 0", rateLimitCalls.Load())
	}
	if len(res.RateLimitsRaw) != 0 {
		t.Fatalf("RateLimitsRaw = %s, want empty", res.RateLimitsRaw)
	}
	if got := modelCalls.Load(); got != 20 {
		t.Fatalf("model/list called %d times, want max-page cap 20", got)
	}
	var merged struct {
		Data []json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(res.ModelsRaw, &merged); err != nil {
		t.Fatalf("Unmarshal ModelsRaw: %v", err)
	}
	if len(merged.Data) != 20 {
		t.Fatalf("len(ModelsRaw.data) = %d, want 20", len(merged.Data))
	}
}

func TestProbeNullAccountAndClosedClient(t *testing.T) {
	pp := newPipePair()
	defer pp.closePeer()

	var rateLimitCalls atomic.Int32
	go func() {
		sc := bufio.NewScanner(pp.peerR)
		for sc.Scan() {
			var req struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
			}
			if err := json.Unmarshal(sc.Bytes(), &req); err != nil {
				return
			}
			if req.Method == "account/rateLimits/read" {
				rateLimitCalls.Add(1)
			}
			b, _ := json.Marshal(map[string]any{
				"id":     req.ID,
				"result": map[string]any{"account": nil, "requiresOpenaiAuth": true},
			})
			_, _ = fmt.Fprintf(pp.peerW, "%s\n", b)
		}
	}()

	sc, err := codexapp.New().Attach(context.Background(), pp.client, dialect.Callbacks{}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	client := sc.(*codexapp.Client)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	res, err := client.Probe(ctx, false)
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	if rateLimitCalls.Load() != 0 || len(res.RateLimitsRaw) != 0 || len(res.ModelsRaw) != 0 {
		t.Fatalf("unexpected probe result for null account: calls=%d res=%+v", rateLimitCalls.Load(), res)
	}

	if err := client.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := client.Probe(ctx, false); !errors.Is(err, dialect.ErrClientClosed) {
		t.Fatalf("Probe on closed client = %v, want ErrClientClosed", err)
	}
}

func TestPassiveQuotaSignalNotifications(t *testing.T) {
	pp := newPipePair()
	defer pp.closePeer()

	rec := &sinkRecorder{}
	type sig struct {
		provider dialect.Provider
		method   string
		raw      json.RawMessage
	}
	var mu sync.Mutex
	var got []sig
	allDone := make(chan struct{})

	sc, err := codexapp.New().Attach(context.Background(), pp.client, dialect.Callbacks{
		Sink: rec,
		OnQuotaSignal: func(provider dialect.Provider, method string, raw json.RawMessage) {
			mu.Lock()
			got = append(got, sig{provider: provider, method: method, raw: raw})
			n := len(got)
			mu.Unlock()
			if n == 3 {
				close(allDone)
			}
		},
	}, dialect.AttachOptions{ServerID: "srv-codex", AccountID: "acc-1"})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer func() { _ = sc.Close() }()

	frames := []string{
		`{"method":"account/rateLimits/updated","params":{"rateLimits":{"primary":{"usedPercent":42}}}}`,
		`{"method":"account/updated","params":{"authMode":"chatgpt"}}`,
		`{"method":"account/login/completed","params":{"loginId":"l1","success":true}}`,
	}
	for _, f := range frames {
		if _, err := fmt.Fprintf(pp.peerW, "%s\n", f); err != nil {
			t.Fatalf("write frame: %v", err)
		}
	}

	select {
	case <-allDone:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for 3 OnQuotaSignal callbacks")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(got) != 3 {
		t.Fatalf("got %d signals, want 3", len(got))
	}
	wantMethods := []string{"account/rateLimits/updated", "account/updated", "account/login/completed"}
	for i, want := range wantMethods {
		if got[i].provider != dialect.ProviderCodex || got[i].method != want || len(got[i].raw) == 0 {
			t.Fatalf("signal[%d] = %+v, want provider=codex method=%s", i, got[i], want)
		}
	}

	var rawCount int
	for _, env := range rec.snapshot() {
		if env.Kind == activity.KindRawFrame {
			rawCount++
		}
	}
	if rawCount < 3 {
		t.Fatalf("expected >= 3 L2 raw.frame envelopes preserved, got %d", rawCount)
	}
}

func TestProbeRedactsEmailInRawFramePreservesRPCResult(t *testing.T) {
	const rawEmail = "user@example.com"
	pp := newPipePair()
	defer pp.closePeer()

	rec := &sinkRecorder{}
	go func() {
		sc := bufio.NewScanner(pp.peerR)
		for sc.Scan() {
			var req struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
			}
			if err := json.Unmarshal(sc.Bytes(), &req); err != nil {
				return
			}
			var respObj any
			switch req.Method {
			case "account/read":
				respObj = map[string]any{
					"account": map[string]any{
						"type":     "chatgpt",
						"email":    rawEmail,
						"planType": "pro",
					},
					"email":              rawEmail,
					"requiresOpenaiAuth": true,
				}
			case "account/rateLimits/read":
				respObj = map[string]any{
					"rateLimits": map[string]any{
						"primary": map[string]any{
							"usedPercent":        15,
							"windowDurationMins": 300,
							"resetsAt":           1800000000,
						},
					},
				}
			default:
				respObj = map[string]any{"data": []any{}}
			}
			b, _ := json.Marshal(map[string]any{"id": req.ID, "result": respObj})
			_, _ = fmt.Fprintf(pp.peerW, "%s\n", b)
		}
	}()

	gotUpdated := make(chan json.RawMessage, 1)
	sc, err := codexapp.New().Attach(context.Background(), pp.client, dialect.Callbacks{
		Sink: rec,
		OnQuotaSignal: func(_ dialect.Provider, method string, raw json.RawMessage) {
			if method == "account/updated" {
				gotUpdated <- raw
			}
		},
	}, dialect.AttachOptions{ServerID: "srv-codex", AccountID: "acc-redact"})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	client := sc.(*codexapp.Client)
	defer func() { _ = client.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	res, err := client.Probe(ctx, false)
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	if !bytes.Contains(res.AccountRaw, []byte(rawEmail)) {
		t.Fatalf("Probe AccountRaw lost raw email for identity hashing: %s", res.AccountRaw)
	}

	acctResp, err := client.AccountRead(ctx, false)
	if err != nil {
		t.Fatalf("AccountRead: %v", err)
	}
	if !bytes.Contains(acctResp.Account, []byte(rawEmail)) {
		t.Fatalf("AccountRead lost raw email: %s", acctResp.Account)
	}

	// Emit account/updated notification containing raw email.
	if _, err := fmt.Fprintf(pp.peerW, `{"method":"account/updated","params":{"authMode":"chatgpt","email":%q}}`+"\n", rawEmail); err != nil {
		t.Fatalf("write account/updated: %v", err)
	}
	select {
	case rawSig := <-gotUpdated:
		if !bytes.Contains(rawSig, []byte(rawEmail)) {
			t.Fatalf("OnQuotaSignal lost raw email for identity hashing: %s", rawSig)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for account/updated signal")
	}

	var sawRedacted bool
	var sawRateLimitNum bool
	for _, env := range rec.snapshot() {
		if bytes.Contains(env.Raw, []byte(rawEmail)) || bytes.Contains(env.Payload, []byte(rawEmail)) {
			t.Fatalf("raw email leaked into activity envelope kind=%s raw=%s payload=%s", env.Kind, env.Raw, env.Payload)
		}
		if env.Kind == activity.KindRawFrame && bytes.Contains(env.Raw, []byte(activity.RedactedPlaceholder)) {
			sawRedacted = true
		}
		if env.Kind == activity.KindRawFrame && bytes.Contains(env.Raw, []byte(`"resetsAt":1800000000`)) {
			sawRateLimitNum = true
		}
	}
	if !sawRedacted {
		t.Fatal("expected redacted placeholder in L2 raw.frame for account/read & account/updated")
	}
	if !sawRateLimitNum {
		t.Fatal("expected numeric resetsAt preserved in L2 raw.frame")
	}
}
