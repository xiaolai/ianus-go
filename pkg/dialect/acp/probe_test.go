package acp_test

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

	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/dialect/acp"
)

func TestStartSessionCapturesCatalogAndClones(t *testing.T) {
	pp := newPipePair()
	defer pp.closePeer()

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
			if req.Method == "session/new" {
				b, _ := json.Marshal(map[string]any{
					"jsonrpc": "2.0",
					"id":      req.ID,
					"result": map[string]any{
						"sessionId": "sess-native-1",
						"models": map[string]any{
							"currentModelId":  "gemini-3-pro",
							"availableModels": []map[string]any{{"modelId": "gemini-3-pro", "name": "Gemini 3 Pro"}},
						},
						"modes": map[string]any{
							"currentModeId":  "code",
							"availableModes": []map[string]any{{"id": "code", "name": "Code"}},
						},
						"configOptions": []map[string]any{
							{"id": "thinking_level", "currentValue": "high"},
						},
						"_meta": map[string]any{
							"thinkingLevels": []string{"low", "medium", "high"},
							"tier":           "pro",
						},
					},
				})
				_, _ = fmt.Fprintf(pp.peerW, "%s\n", b)
			}
		}
	}()

	sc, err := acp.NewAgy().Attach(context.Background(), pp.client, dialect.Callbacks{}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	client := sc.(*acp.Client)
	defer func() { _ = client.Close() }()

	if _, ok := client.SessionCatalog(); ok {
		t.Fatal("expected SessionCatalog() == false before session/new")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	nativeID, err := client.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s1", CWD: "/tmp/work"})
	if err != nil || nativeID != "sess-native-1" {
		t.Fatalf("StartSession = (%q, %v), want sess-native-1", nativeID, err)
	}

	cat, ok := client.SessionCatalog()
	if !ok {
		t.Fatal("expected SessionCatalog() == true after StartSession")
	}
	for name, slice := range map[string]json.RawMessage{
		"Models":        cat.Models,
		"Modes":         cat.Modes,
		"ConfigOptions": cat.ConfigOptions,
		"Meta":          cat.Meta,
		"Raw":           cat.Raw,
	} {
		if len(slice) == 0 {
			t.Fatalf("SessionCatalog.%s is empty", name)
		}
	}
	if !bytes.Contains(cat.Models, []byte(`"gemini-3-pro"`)) {
		t.Fatalf("Models = %s, missing gemini-3-pro", cat.Models)
	}
	if !bytes.Contains(cat.Meta, []byte(`"tier":"pro"`)) {
		t.Fatalf("Meta = %s, missing tier", cat.Meta)
	}

	// Mutate returned slices and confirm cached catalog remains untouched.
	origModels := append([]byte(nil), cat.Models...)
	origModes := append([]byte(nil), cat.Modes...)
	origConfig := append([]byte(nil), cat.ConfigOptions...)
	origMeta := append([]byte(nil), cat.Meta...)
	origRaw := append([]byte(nil), cat.Raw...)

	cat.Models[0] = 'X'
	cat.Modes[0] = 'X'
	cat.ConfigOptions[0] = 'X'
	cat.Meta[0] = 'X'
	cat.Raw[0] = 'X'

	cat2, ok := client.SessionCatalog()
	if !ok {
		t.Fatal("SessionCatalog() second call returned false")
	}
	if !bytes.Equal(cat2.Models, origModels) ||
		!bytes.Equal(cat2.Modes, origModes) ||
		!bytes.Equal(cat2.ConfigOptions, origConfig) ||
		!bytes.Equal(cat2.Meta, origMeta) ||
		!bytes.Equal(cat2.Raw, origRaw) {
		t.Fatal("SessionCatalog() aliased internal JSON buffers across calls")
	}
}

func TestProbeCatalogCachesAndClosesTempSession(t *testing.T) {
	pp := newPipePair()
	defer pp.closePeer()

	var mu sync.Mutex
	var methods []string
	var closedIDs []string
	var newCalls atomic.Int32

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

			switch req.Method {
			case "session/new":
				newCalls.Add(1)
				b, _ := json.Marshal(map[string]any{
					"jsonrpc": "2.0",
					"id":      req.ID,
					"result": map[string]any{
						"sessionId": "probe-sess-1",
						"models":    map[string]any{"currentModelId": "grok-4.7"},
						"_meta":     map[string]any{"tier": "supergrok"},
					},
				})
				_, _ = fmt.Fprintf(pp.peerW, "%s\n", b)
			case "session/close":
				var p struct {
					SessionID string `json:"sessionId"`
				}
				_ = json.Unmarshal(req.Params, &p)
				mu.Lock()
				closedIDs = append(closedIDs, p.SessionID)
				mu.Unlock()
				// Return -32601 on close to verify best-effort tolerance.
				b, _ := json.Marshal(map[string]any{
					"jsonrpc": "2.0",
					"id":      req.ID,
					"error":   map[string]any{"code": -32601, "message": "method not found"},
				})
				_, _ = fmt.Fprintf(pp.peerW, "%s\n", b)
			}
		}
	}()

	sc, err := acp.NewGrok().Attach(context.Background(), pp.client, dialect.Callbacks{}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	client := sc.(*acp.Client)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	cat1, err := client.ProbeCatalog(ctx, "/tmp/work")
	if err != nil {
		t.Fatalf("ProbeCatalog #1: %v", err)
	}
	if !bytes.Contains(cat1.Models, []byte(`"grok-4.7"`)) {
		t.Fatalf("Models = %s, want grok-4.7", cat1.Models)
	}

	// Second call must hit cache with zero extra RPC calls.
	cat2, err := client.ProbeCatalog(ctx, "/tmp/work2")
	if err != nil {
		t.Fatalf("ProbeCatalog #2: %v", err)
	}
	if !bytes.Equal(cat1.Raw, cat2.Raw) {
		t.Fatalf("cached Raw mismatch: %s vs %s", cat1.Raw, cat2.Raw)
	}

	mu.Lock()
	gotMethods := slices.Clone(methods)
	gotClosed := slices.Clone(closedIDs)
	mu.Unlock()

	if newCalls.Load() != 1 {
		t.Fatalf("session/new called %d times, want 1", newCalls.Load())
	}
	if !slices.Equal(gotMethods, []string{"session/new", "session/close"}) {
		t.Fatalf("RPC sequence = %v, want [session/new session/close]", gotMethods)
	}
	if !slices.Equal(gotClosed, []string{"probe-sess-1"}) {
		t.Fatalf("closedIDs = %v, want [probe-sess-1]", gotClosed)
	}

	if err := client.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := client.ProbeCatalog(ctx, "/tmp/work"); !errors.Is(err, dialect.ErrClientClosed) {
		t.Fatalf("ProbeCatalog on closed client = %v, want ErrClientClosed", err)
	}
}
