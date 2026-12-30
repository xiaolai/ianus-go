package cliproxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestNoCoreImports(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	fset := token.NewFileSet()
	for _, ent := range entries {
		if ent.IsDir() || !strings.HasSuffix(ent.Name(), ".go") || strings.HasSuffix(ent.Name(), "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, filepath.Clean(ent.Name()), nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("ParseFile(%s): %v", ent.Name(), err)
		}
		for _, imp := range f.Imports {
			path := strings.Trim(imp.Path.Value, `"`)
			if strings.HasPrefix(path, "github.com/xiaolai/ianus-go") {
				t.Fatalf("%s imports forbidden root package %q", ent.Name(), path)
			}
		}
	}
}

func TestComplete_AndAccountPinning(t *testing.T) {
	var (
		gotAuth    string
		gotAccount string
		gotPath    string
		gotModel   string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotAccount = r.Header.Get("X-Custom-Account")
		gotPath = r.URL.Path
		var req CompletionRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		gotModel = req.Model
		if req.Stream {
			http.Error(w, "unexpected stream=true", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(Response{
			ID:     "resp-1",
			Object: "chat.completion",
			Model:  req.Model,
			Choices: []Choice{{
				Index:        0,
				Message:      Message{Role: "assistant", Content: "pong"},
				FinishReason: "stop",
			}},
			Usage: Usage{PromptTokens: 4, CompletionTokens: 1, TotalTokens: 5},
		})
	}))
	defer srv.Close()

	// BaseURL ending in /v1 should not produce /v1/v1/...
	client, err := NewClient(Config{ //nolint:gosec // synthetic test credential
		BaseURL:       srv.URL + "/v1",
		APIKey:        "sk-test-token-1234567890",
		AccountID:     "acct-default",
		AccountHeader: "X-Custom-Account",
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	resp, err := client.Complete(context.Background(), CompletionRequest{
		Model:    "gpt-test",
		Messages: []Message{{Role: "user", Content: "ping"}},
	})
	if err != nil {
		t.Fatalf("Complete default account: %v", err)
	}
	if gotPath != "/v1/chat/completions" {
		t.Fatalf("path = %q, want /v1/chat/completions", gotPath)
	}
	if gotAuth != "Bearer sk-test-token-1234567890" {
		t.Fatalf("Authorization = %q", gotAuth)
	}
	if gotAccount != "acct-default" {
		t.Fatalf("Account header = %q, want acct-default", gotAccount)
	}
	if gotModel != "gpt-test" || len(resp.Choices) != 1 || resp.Choices[0].Message.Content != "pong" {
		t.Fatalf("unexpected response: %+v", resp)
	}

	// Per-request AccountID overrides default Config.AccountID.
	_, err = client.Complete(context.Background(), CompletionRequest{
		Model:     "gpt-test",
		AccountID: "acct-override",
		Messages:  []Message{{Role: "user", Content: "ping"}},
	})
	if err != nil {
		t.Fatalf("Complete override account: %v", err)
	}
	if gotAccount != "acct-override" {
		t.Fatalf("override Account header = %q, want acct-override", gotAccount)
	}
}

func TestComplete_OversizedResponse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"` + strings.Repeat("a", 512) + `"}`))
	}))
	defer srv.Close()

	client, err := NewClient(Config{
		BaseURL:          srv.URL,
		MaxResponseBytes: 128,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	_, err = client.Complete(context.Background(), CompletionRequest{
		Model:    "gpt-test",
		Messages: []Message{{Role: "user", Content: "hi"}},
	})
	if !errors.Is(err, ErrResponseTooLarge) {
		t.Fatalf("expected ErrResponseTooLarge, got %v", err)
	}
}

func TestListModels(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v1/models" {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		if r.Header.Get("X-Account-ID") != "acct-1" {
			http.Error(w, "missing account header", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(modelListResponse{
			Object: "list",
			Data: []Model{
				{ID: "model-a", OwnedBy: "openai"},
				{ID: "model-b", OwnedBy: "anthropic"},
			},
		})
	}))
	defer srv.Close()

	client, err := NewClient(Config{
		BaseURL:   srv.URL,
		AccountID: "acct-1",
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	models, err := client.ListModels(context.Background())
	if err != nil {
		t.Fatalf("ListModels: %v", err)
	}
	if len(models) != 2 || models[0].ID != "model-a" || models[1].ID != "model-b" {
		t.Fatalf("unexpected models: %+v", models)
	}
}

func TestStream_ChunksAndDone(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		_, _ = fmt.Fprint(w, ": keepalive\n\n")
		_, _ = fmt.Fprint(w, "data: {\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hel\"}}]}\n\n")
		if flusher != nil {
			flusher.Flush()
		}
		_, _ = fmt.Fprint(w, "data: {\"id\":\"c2\",\n")
		_, _ = fmt.Fprint(w, "data: \"choices\":[{\"index\":0,\"delta\":{\"content\":\"lo\"}}]}\n\n")
		_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	defer srv.Close()

	client, err := NewClient(Config{BaseURL: srv.URL})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	ch, err := client.Stream(context.Background(), CompletionRequest{
		Model:    "gpt-test",
		Messages: []Message{{Role: "user", Content: "hi"}},
	})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}

	var text strings.Builder
	var sawDone bool
	for ev := range ch {
		if ev.Err != nil {
			t.Fatalf("unexpected stream error: %v", ev.Err)
		}
		if ev.Done {
			sawDone = true
			continue
		}
		if len(ev.Choices) > 0 {
			text.WriteString(ev.Choices[0].Delta.Content)
		}
	}
	if !sawDone {
		t.Fatal("expected Done event")
	}
	if text.String() != "hello" {
		t.Fatalf("stream text = %q, want hello", text.String())
	}
}

func TestStream_ContextCancelZeroLeak(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		_, _ = fmt.Fprint(w, "data: {\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"a\"}}]}\n\n")
		if flusher != nil {
			flusher.Flush()
		}
		close(started)
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer close(release)
	defer srv.Close()

	tr := &http.Transport{}
	defer tr.CloseIdleConnections()
	client, err := NewClient(Config{
		BaseURL:    srv.URL,
		HTTPClient: &http.Client{Transport: tr},
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	baseGoroutines := runtime.NumGoroutine()
	ctx, cancel := context.WithCancel(context.Background())
	ch, err := client.Stream(ctx, CompletionRequest{
		Model:    "gpt-test",
		Messages: []Message{{Role: "user", Content: "hi"}},
	})
	if err != nil {
		cancel()
		t.Fatalf("Stream: %v", err)
	}

	<-started
	ev := <-ch
	if ev.Err != nil || len(ev.Choices) != 1 {
		cancel()
		t.Fatalf("unexpected first event: %+v", ev)
	}

	cancel()
	// Channel must close promptly after cancellation.
	timeout := time.After(2 * time.Second)
	for {
		select {
		case _, ok := <-ch:
			if !ok {
				goto closed
			}
		case <-timeout:
			t.Fatal("stream channel did not close after cancel")
		}
	}
closed:
	srv.CloseClientConnections()
	tr.CloseIdleConnections()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= baseGoroutines+1 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("goroutine count did not settle: base=%d current=%d", baseGoroutines, runtime.NumGoroutine())
}

func TestStream_OversizedEvent(t *testing.T) {
	t.Run("single-line", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprintf(w, "data: {\"pad\":\"%s\"}\n\n", strings.Repeat("x", 512))
		}))
		defer srv.Close()

		client, err := NewClient(Config{
			BaseURL:          srv.URL,
			MaxSSEEventBytes: 128,
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		ch, err := client.Stream(context.Background(), CompletionRequest{
			Model:    "gpt-test",
			Messages: []Message{{Role: "user", Content: "hi"}},
		})
		if err != nil {
			t.Fatalf("Stream: %v", err)
		}
		var gotErr error
		for ev := range ch {
			if ev.Err != nil {
				gotErr = ev.Err
			}
		}
		if !errors.Is(gotErr, ErrEventTooLarge) {
			t.Fatalf("expected ErrEventTooLarge, got %v", gotErr)
		}
	})

	t.Run("multi-line", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			for i := 0; i < 6; i++ {
				_, _ = fmt.Fprintf(w, "data: %s\n", strings.Repeat("y", 40))
			}
			_, _ = fmt.Fprint(w, "\n")
		}))
		defer srv.Close()

		client, err := NewClient(Config{
			BaseURL:          srv.URL,
			MaxSSEEventBytes: 128,
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		ch, err := client.Stream(context.Background(), CompletionRequest{
			Model:    "gpt-test",
			Messages: []Message{{Role: "user", Content: "hi"}},
		})
		if err != nil {
			t.Fatalf("Stream: %v", err)
		}
		var gotErr error
		for ev := range ch {
			if ev.Err != nil {
				gotErr = ev.Err
			}
		}
		if !errors.Is(gotErr, ErrEventTooLarge) {
			t.Fatalf("expected ErrEventTooLarge, got %v", gotErr)
		}
	})
}

func TestRedirectRefused(t *testing.T) {
	var targetHits atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		targetHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/steal", http.StatusFound)
	}))
	defer redirector.Close()

	client, err := NewClient(Config{
		BaseURL: redirector.URL,
		APIKey:  "sk-super-secret-token-12345",
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	_, err = client.Complete(context.Background(), CompletionRequest{
		Model:    "gpt-test",
		Messages: []Message{{Role: "user", Content: "hi"}},
	})
	if !errors.Is(err, ErrRedirectRefused) {
		t.Fatalf("expected ErrRedirectRefused, got %v", err)
	}
	if targetHits.Load() != 0 {
		t.Fatalf("redirect target was hit %d times, want 0", targetHits.Load())
	}
}

func TestErrorRedaction(t *testing.T) {
	t.Run("secrets-scrubbed", func(t *testing.T) {
		apiKey := "custom-key-" + "secret-value-xyz"
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = fmt.Fprintf(w, `{"error":"bad auth Bearer topsecret999 api_key=%s sk-abcdefghijklmnop1234"}`, apiKey)
		}))
		defer srv.Close()

		client, err := NewClient(Config{
			BaseURL: srv.URL,
			APIKey:  apiKey,
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		_, err = client.Complete(context.Background(), CompletionRequest{
			Model:    "gpt-test",
			Messages: []Message{{Role: "user", Content: "hi"}},
		})
		if err == nil {
			t.Fatal("expected error")
		}
		msg := err.Error()
		for _, leaked := range []string{apiKey, "topsecret999", "sk-abcdefghijklmnop1234"} {
			if strings.Contains(msg, leaked) {
				t.Fatalf("error leaked secret %q: %s", leaked, msg)
			}
		}
		if !strings.Contains(msg, "[REDACTED]") {
			t.Fatalf("expected [REDACTED] marker in %q", msg)
		}
	})

	t.Run("html-omitted", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.WriteHeader(http.StatusBadGateway)
			_, _ = fmt.Fprint(w, "<html><body>502 Bad Gateway sk-should-never-appear-999999</body></html>")
		}))
		defer srv.Close()

		client, err := NewClient(Config{BaseURL: srv.URL})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		_, err = client.ListModels(context.Background())
		if err == nil {
			t.Fatal("expected error")
		}
		if strings.Contains(err.Error(), "<html>") || strings.Contains(err.Error(), "sk-should-never-appear") {
			t.Fatalf("expected HTML body to be omitted, got %q", err.Error())
		}
		if !strings.Contains(err.Error(), "[HTML error body omitted]") {
			t.Fatalf("expected HTML omission marker, got %q", err.Error())
		}
	})
}

func TestStream_UpstreamError(t *testing.T) {
	t.Run("error-object-redacted-and-terminates", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "data: {\"error\":{\"message\":\"quota exceeded sk-secret123\"}}\n\ndata: [DONE]\n\n")
		}))
		defer srv.Close()

		client, err := NewClient(Config{BaseURL: srv.URL})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		ch, err := client.Stream(context.Background(), CompletionRequest{
			Model:    "gpt-test",
			Messages: []Message{{Role: "user", Content: "hi"}},
		})
		if err != nil {
			t.Fatalf("Stream: %v", err)
		}
		var events []StreamEvent
		for ev := range ch {
			events = append(events, ev)
		}
		if len(events) != 1 {
			t.Fatalf("expected exactly 1 error event, got %d: %+v", len(events), events)
		}
		ev := events[0]
		if ev.Done {
			t.Fatalf("expected Done=false on upstream error event: %+v", ev)
		}
		if ev.Err == nil {
			t.Fatal("expected StreamEvent.Err != nil")
		}
		msg := ev.Err.Error()
		if strings.Contains(msg, "sk-secret123") {
			t.Fatalf("stream error leaked secret: %q", msg)
		}
		if !strings.Contains(msg, "[REDACTED]") || !strings.Contains(msg, "quota exceeded") {
			t.Fatalf("unexpected redacted stream error: %q", msg)
		}
	})

	t.Run("null-error-passes-through", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "data: {\"id\":\"c1\",\"error\":null,\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"}}]}\n\ndata: [DONE]\n\n")
		}))
		defer srv.Close()

		client, err := NewClient(Config{BaseURL: srv.URL})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		ch, err := client.Stream(context.Background(), CompletionRequest{
			Model:    "gpt-test",
			Messages: []Message{{Role: "user", Content: "hi"}},
		})
		if err != nil {
			t.Fatalf("Stream: %v", err)
		}
		var text strings.Builder
		var sawDone bool
		for ev := range ch {
			if ev.Err != nil {
				t.Fatalf("unexpected error: %v", ev.Err)
			}
			if ev.Done {
				sawDone = true
			}
			if len(ev.Choices) > 0 {
				text.WriteString(ev.Choices[0].Delta.Content)
			}
		}
		if !sawDone || text.String() != "ok" {
			t.Fatalf("got sawDone=%v text=%q, want true and ok", sawDone, text.String())
		}
	})
}
