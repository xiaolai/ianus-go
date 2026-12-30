package rpc_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/xiaolai/ianus-go/pkg/rpc"
)

func wsURL(srv *httptest.Server, path string) string {
	return "ws" + strings.TrimPrefix(srv.URL, "http") + path
}

func TestDialWebSocketRoundTripReverseRequestAndNotification(t *testing.T) {
	var gotAuth atomic.Value
	var gotCustom atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth.Store(r.Header.Get("Authorization"))
		gotCustom.Store(r.Header.Get("X-Capability-Token"))
		ws, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = ws.CloseNow() }()

		ctx := r.Context()
		// Read outbound RPC request from client.
		_, data, err := ws.Read(ctx)
		if err != nil {
			return
		}
		var req struct {
			ID     rpc.ID `json:"id"`
			Method string `json:"method"`
		}
		if err := json.Unmarshal(data, &req); err != nil {
			return
		}
		// Send reverse server->client request first.
		rev := []byte(`{"jsonrpc":"2.0","id":"srv-1","method":"approval/ask","params":{"cmd":"ls"}}`)
		if err := ws.Write(ctx, websocket.MessageText, rev); err != nil {
			return
		}
		_, revRespBytes, err := ws.Read(ctx)
		if err != nil {
			return
		}
		var revResp struct {
			ID     rpc.ID          `json:"id"`
			Result json.RawMessage `json:"result"`
		}
		if err := json.Unmarshal(revRespBytes, &revResp); err != nil {
			return
		}
		// Emit pretty-printed multi-line notification.
		notif := []byte("{\n  \"jsonrpc\": \"2.0\",\n  \"method\": \"session/update\",\n  \"params\": {\"ok\": true}\n}")
		if err := ws.Write(ctx, websocket.MessageText, notif); err != nil {
			return
		}
		// Reply to the original client call.
		reply := fmt.Sprintf(`{"jsonrpc":"2.0","id":%s,"result":{"method":%q,"rev":%s}}`, req.ID.String(), req.Method, string(revResp.Result))
		_ = ws.Write(ctx, websocket.MessageText, []byte(reply))
		// Wait until client closes.
		_, _, _ = ws.Read(ctx)
	}))
	defer srv.Close()

	notifCh := make(chan rpc.IncomingNotification, 1)
	var revCalled atomic.Bool
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	headers := make(http.Header)
	headers.Set("X-Capability-Token", "cap-secret-123")
	conn, err := rpc.DialWebSocket(ctx, wsURL(srv, "/rpc"), rpc.WebSocketOptions{
		BearerToken: "bearer-secret-456",
		Headers:     headers,
		ConnOptions: rpc.ConnOptions{
			OnRequest: func(_ context.Context, req rpc.IncomingRequest) (any, *rpc.RPCError) {
				if req.Method != "approval/ask" {
					return nil, &rpc.RPCError{Code: rpc.CodeMethodNotFound, Message: "unexpected"}
				}
				revCalled.Store(true)
				return map[string]string{"decision": "allow"}, nil
			},
			OnNotification: func(n rpc.IncomingNotification) {
				notifCh <- n
			},
		},
	})
	if err != nil {
		t.Fatalf("DialWebSocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	var out struct {
		Method string            `json:"method"`
		Rev    map[string]string `json:"rev"`
	}
	if err := conn.Call(ctx, "turn/start", map[string]string{"prompt": "hi"}, &out); err != nil {
		t.Fatalf("Call: %v", err)
	}
	if out.Method != "turn/start" || out.Rev["decision"] != "allow" || !revCalled.Load() {
		t.Fatalf("unexpected call result: %+v revCalled=%v", out, revCalled.Load())
	}
	if err := conn.DrainNotifications(ctx); err != nil {
		t.Fatalf("DrainNotifications: %v", err)
	}
	select {
	case n := <-notifCh:
		if n.Method != "session/update" {
			t.Fatalf("notif method = %q, want session/update", n.Method)
		}
	default:
		t.Fatal("expected notification")
	}
	if got := gotAuth.Load(); got != "Bearer bearer-secret-456" {
		t.Fatalf("Authorization = %v, want Bearer bearer-secret-456", got)
	}
	if got := gotCustom.Load(); got != "cap-secret-123" {
		t.Fatalf("X-Capability-Token = %v, want cap-secret-123", got)
	}
}

func TestDialWebSocketRejectsInvalidSchemesAndHeaders(t *testing.T) {
	ctx := context.Background()
	for _, bad := range []string{"", "http://127.0.0.1:8080/ws", "https://example.com/ws", "ftp://example.com/ws", "ws://"} {
		if _, err := rpc.DialWebSocket(ctx, bad, rpc.WebSocketOptions{}); !errors.Is(err, rpc.ErrInvalidWebSocketURL) {
			t.Fatalf("DialWebSocket(%q) err = %v, want ErrInvalidWebSocketURL", bad, err)
		}
	}
	hdr := make(http.Header)
	hdr.Set("Authorization", "Basic abc")
	if _, err := rpc.DialWebSocket(ctx, "ws://127.0.0.1:1/rpc", rpc.WebSocketOptions{
		BearerToken: "tok",
		Headers:     hdr,
	}); !errors.Is(err, rpc.ErrInvalidHeader) {
		t.Fatalf("expected ErrInvalidHeader on conflicting auth headers, got %v", err)
	}
	if _, err := rpc.DialWebSocket(ctx, "ws://127.0.0.1:1/rpc", rpc.WebSocketOptions{
		BearerToken: "bad\r\ntok",
	}); !errors.Is(err, rpc.ErrInvalidHeader) {
		t.Fatalf("expected ErrInvalidHeader on CRLF bearer token, got %v", err)
	}
}

func TestDialWebSocketRedactsSecretsInErrors(t *testing.T) {
	const bearer = "ultra-secret-bearer-token"
	const capTok = "ultra-secret-cap-token"
	const queryTok = "ultra-secret-query-token"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		// Deliberately echo auth/token values in HTTP error status text to verify redaction.
		http.Error(w, "denied "+bearer+" "+capTok+" "+queryTok, http.StatusUnauthorized)
	}))
	defer srv.Close()

	// Wrap transport so the error string definitely includes secret values.
	baseTransport := &roundTripFunc{fn: func(req *http.Request) (*http.Response, error) {
		return nil, fmt.Errorf("dial failed auth=%s cap=%s q=%s",
			req.Header.Get("Authorization"), req.Header.Get("X-Token"), req.URL.Query().Get("token"))
	}}
	hdr := make(http.Header)
	hdr.Set("X-Token", capTok)
	_, err := rpc.DialWebSocket(context.Background(), wsURL(srv, "/rpc?token="+queryTok), rpc.WebSocketOptions{
		BearerToken: bearer,
		Headers:     hdr,
		HTTPClient:  &http.Client{Transport: baseTransport},
	})
	if err == nil {
		t.Fatal("expected dial error")
	}
	for _, secret := range []string{bearer, capTok, queryTok} {
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("error leaked secret %q: %v", secret, err)
		}
	}
	if !strings.Contains(err.Error(), "[REDACTED]") {
		t.Fatalf("expected [REDACTED] placeholder in error: %v", err)
	}
}

type roundTripFunc struct {
	fn func(*http.Request) (*http.Response, error)
}

func (f *roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f.fn(req)
}

func TestDialWebSocketOversizedFrameAndDepthGuard(t *testing.T) {
	const limit = 128
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = ws.CloseNow() }()

		ctx := r.Context()
		// First send a frame that exceeds JSON depth limit (within byte cap).
		deep := strings.Repeat("[", 10) + "1" + strings.Repeat("]", 10)
		_ = ws.Write(ctx, websocket.MessageText, []byte(`{"jsonrpc":"2.0","method":"n","params":`+deep+`}`))
		// Then send a binary frame (should report ErrInvalidJSON).
		_ = ws.Write(ctx, websocket.MessageBinary, []byte(`{"jsonrpc":"2.0","method":"bin"}`))
		// Finally send an oversized text frame exceeding SetReadLimit(limit).
		big := `{"jsonrpc":"2.0","method":"big","params":"` + strings.Repeat("x", limit*2) + `"}`
		_ = ws.Write(ctx, websocket.MessageText, []byte(big))
		_, _, _ = ws.Read(ctx)
	}))
	defer srv.Close()

	var (
		mu   sync.Mutex
		errs []error
	)
	gotTooLarge := make(chan struct{}, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := rpc.DialWebSocket(ctx, wsURL(srv, "/rpc"), rpc.WebSocketOptions{
		ConnOptions: rpc.ConnOptions{
			MaxFrameBytes: limit,
			MaxJSONDepth:  4,
			OnMalformed: func(mErr error, _ json.RawMessage) {
				mu.Lock()
				errs = append(errs, mErr)
				mu.Unlock()
				if errors.Is(mErr, rpc.ErrFrameTooLarge) {
					select {
					case gotTooLarge <- struct{}{}:
					default:
					}
				}
			},
		},
	})
	if err != nil {
		t.Fatalf("DialWebSocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	select {
	case <-gotTooLarge:
	case <-ctx.Done():
		t.Fatalf("timed out waiting for ErrFrameTooLarge; errs=%v", errs)
	}
	select {
	case <-conn.Done():
	case <-ctx.Done():
		t.Fatal("expected connection to close after StatusMessageTooBig")
	}

	mu.Lock()
	defer mu.Unlock()
	var sawDepth, sawInvalid bool
	for _, e := range errs {
		if errors.Is(e, rpc.ErrDepthExceeded) {
			sawDepth = true
		}
		if errors.Is(e, rpc.ErrInvalidJSON) {
			sawInvalid = true
		}
	}
	if !sawDepth || !sawInvalid {
		t.Fatalf("expected depth & invalid-json malformed events; sawDepth=%v sawInvalid=%v errs=%v", sawDepth, sawInvalid, errs)
	}
}

func TestDialWebSocketContextCancel(t *testing.T) {
	// Cancel before dial completes.
	dialCtx, cancelDial := context.WithCancel(context.Background())
	cancelDial()
	if _, err := rpc.DialWebSocket(dialCtx, "ws://127.0.0.1:1/rpc", rpc.WebSocketOptions{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on pre-cancelled dial, got %v", err)
	}

	// Cancel in-flight Call on a silent server.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = ws.CloseNow() }()
		for {
			if _, _, err := ws.Read(r.Context()); err != nil {
				return
			}
		}
	}))
	defer srv.Close()

	conn, err := rpc.DialWebSocket(context.Background(), wsURL(srv, "/rpc"), rpc.WebSocketOptions{})
	if err != nil {
		t.Fatalf("DialWebSocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	callCtx, cancelCall := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancelCall()
	if err := conn.Call(callCtx, "hang/forever", nil, nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}
}
