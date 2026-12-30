package codexapp_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/dialect/codexapp"
)

func TestOnMalformedAndEvictedAccountFramesRedactEmails(t *testing.T) {
	pp := newPipePair()

	var (
		mu       sync.Mutex
		envs     []activity.Envelope
		protRaws []json.RawMessage
	)
	sc, err := codexapp.New().Attach(context.Background(), pp.client, dialect.Callbacks{
		Sink: dialect.EventSinkFunc(func(env activity.Envelope) {
			mu.Lock()
			envs = append(envs, env)
			mu.Unlock()
		}),
		OnProtocolErr: func(_ error, raw json.RawMessage) {
			mu.Lock()
			protRaws = append(protRaws, raw)
			mu.Unlock()
		},
	}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer func() { _ = sc.Close() }()
	defer pp.closePeer()

	go func() {
		scan := bufio.NewScanner(pp.peerR)
		for scan.Scan() {
			var msg struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
			}
			if json.Unmarshal(scan.Bytes(), &msg) != nil {
				continue
			}
			if msg.Method == "initialize" {
				_, _ = fmt.Fprintf(pp.peerW, `{"id":%s,"result":{"userAgent":"codex/test"}}`+"\n", msg.ID)
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := sc.Initialize(ctx); err != nil {
		t.Fatalf("Initialize: %v", err)
	}

	const (
		emailMalformed = "malformed-late@example.com"
		emailEvicted   = "evicted-late@example.com"
		emailErrData   = "errdata-late@example.com"
	)

	// 1. Malformed non-JSON frame with email triggers OnMalformed -> ProtocolErr.
	_, _ = fmt.Fprintf(pp.peerW, `{"id":999,"result":{"account":{"email":"%s"`+"\n", emailMalformed)
	// 2. Late unmatched JSON response with nested result.profile.email (no correlation ID).
	_, _ = fmt.Fprintf(pp.peerW, `{"id":888,"result":{"profile":{"email":"%s"}}}`+"\n", emailEvicted)
	// 3. Late unmatched JSON error response with error.data.email (no correlation ID).
	_, _ = fmt.Fprintf(pp.peerW, `{"id":777,"error":{"code":-32000,"message":"fail","data":{"email":"%s"}}}`+"\n", emailErrData)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		nEnvs := len(envs)
		nProt := len(protRaws)
		mu.Unlock()
		if nProt >= 1 && nEnvs >= 3 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(protRaws) == 0 {
		t.Fatal("expected at least one OnProtocolErr callback for malformed frame")
	}
	for _, raw := range protRaws {
		if strings.Contains(string(raw), emailMalformed) {
			t.Fatalf("OnProtocolErr leaked email: %s", raw)
		}
	}
	for _, env := range envs {
		for _, leak := range []string{emailMalformed, emailEvicted, emailErrData} {
			if strings.Contains(string(env.Raw), leak) || strings.Contains(string(env.Payload), leak) {
				t.Fatalf("activity envelope leaked %q: kind=%s raw=%s payload=%s", leak, env.Kind, env.Raw, env.Payload)
			}
		}
	}
}

func TestTurnStartClosePreservesAlreadyDeliveredCompletedResult(t *testing.T) {
	pp := newPipePair()
	sc, err := codexapp.New().Attach(context.Background(), pp.client, dialect.Callbacks{}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer func() { _ = sc.Close() }()

	go func() {
		scan := bufio.NewScanner(pp.peerR)
		for scan.Scan() {
			var msg struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
			}
			if json.Unmarshal(scan.Bytes(), &msg) != nil {
				continue
			}
			switch msg.Method {
			case "initialize":
				_, _ = fmt.Fprintf(pp.peerW, `{"id":%s,"result":{"userAgent":"codex/test"}}`+"\n", msg.ID)
			case "thread/start":
				_, _ = fmt.Fprintf(pp.peerW, `{"id":%s,"result":{"thread":{"id":"thr-preserve"}}}`+"\n", msg.ID)
			case "turn/start":
				// Send turn/completed notification without answering turn/start, then close immediately.
				_, _ = fmt.Fprintf(pp.peerW, `{"method":"turn/completed","params":{"threadId":"thr-preserve","turn":{"id":"nt-ok","status":"completed"}}}`+"\n")
				pp.closePeer()
				return
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := sc.Initialize(ctx); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	nativeID, err := sc.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s-preserve", CWD: "/tmp"})
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	res, err := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-preserve", NativeID: nativeID, TurnID: "t-preserve", Prompt: "go"})
	// Because turn/completed has a nativeTurnID while turn/start never returned its id,
	// it stays deferred and cannot falsely bind; close reports lost + ErrClientClosed.
	if res.Status != "lost" || !errors.Is(err, dialect.ErrClientClosed) {
		t.Fatalf("StartTurn = (%+v, %v), want (lost, ErrClientClosed)", res, err)
	}
}

func TestTurnStartClosePreservesBoundCompletedTurn(t *testing.T) {
	pp := newPipePair()
	sc, err := codexapp.New().Attach(context.Background(), pp.client, dialect.Callbacks{}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer func() { _ = sc.Close() }()

	go func() {
		scan := bufio.NewScanner(pp.peerR)
		for scan.Scan() {
			var msg struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
			}
			if json.Unmarshal(scan.Bytes(), &msg) != nil {
				continue
			}
			switch msg.Method {
			case "initialize":
				_, _ = fmt.Fprintf(pp.peerW, `{"id":%s,"result":{"userAgent":"codex/test"}}`+"\n", msg.ID)
			case "thread/start":
				_, _ = fmt.Fprintf(pp.peerW, `{"id":%s,"result":{"thread":{"id":"thr-bound"}}}`+"\n", msg.ID)
			case "turn/start":
				_, _ = fmt.Fprintf(pp.peerW, `{"method":"turn/started","params":{"threadId":"thr-bound","turn":{"id":"nt-bound","status":"inProgress"}}}`+"\n")
				_, _ = fmt.Fprintf(pp.peerW, `{"method":"item/agentMessage/delta","params":{"threadId":"thr-bound","turnId":"nt-bound","delta":"done!"}}`+"\n")
				_, _ = fmt.Fprintf(pp.peerW, `{"method":"turn/completed","params":{"threadId":"thr-bound","turn":{"id":"nt-bound","status":"completed"}}}`+"\n")
				time.Sleep(25 * time.Millisecond)
				pp.closePeer()
				return
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := sc.Initialize(ctx); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	nativeID, err := sc.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s-bound", CWD: "/tmp"})
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	res, err := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-bound", NativeID: nativeID, TurnID: "t-bound", Prompt: "go"})
	if err != nil || res.Status != "completed" || res.Summary != "done!" {
		t.Fatalf("StartTurn = (%+v, %v), want (completed, done!, nil)", res, err)
	}
}
