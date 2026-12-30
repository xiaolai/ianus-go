package claudestream_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/dialect/claudestream"
)

func TestInitializeCapturesInitMetadataAndClones(t *testing.T) {
	pp := newPipePair()
	defer pp.closePeer()

	go func() {
		sc := bufio.NewScanner(pp.peerR)
		for sc.Scan() {
			var req struct {
				Type      string `json:"type"`
				RequestID string `json:"request_id"`
				Request   struct {
					Subtype string `json:"subtype"`
				} `json:"request"`
			}
			if err := json.Unmarshal(sc.Bytes(), &req); err != nil {
				return
			}
			if req.Type == "control_request" && req.Request.Subtype == "initialize" {
				b, _ := json.Marshal(map[string]any{
					"type": "control_response",
					"response": map[string]any{
						"subtype":    "success",
						"request_id": req.RequestID,
						"response": map[string]any{
							"models": []map[string]any{
								{"value": "claude-sonnet-4-20250514", "displayName": "Sonnet 4"},
							},
							"account": map[string]any{
								"email":            "caesar@example.com",
								"subscriptionType": "max",
							},
							"capabilities": map[string]any{
								"thinking": true,
							},
							"pid": 1000,
						},
					},
				})
				_, _ = fmt.Fprintf(pp.peerW, "%s\n", b)
			}
		}
	}()

	sc, err := claudestream.New().Attach(context.Background(), pp.client, dialect.Callbacks{}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	client := sc.(*claudestream.Client)
	defer func() { _ = client.Close() }()

	if _, ok := client.InitMetadata(); ok {
		t.Fatal("expected InitMetadata() == false before Initialize")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	if _, err := client.Initialize(ctx); err != nil {
		t.Fatalf("Initialize: %v", err)
	}

	meta, ok := client.InitMetadata()
	if !ok {
		t.Fatal("expected InitMetadata() == true after Initialize")
	}
	if !bytes.Contains(meta.Models, []byte(`"claude-sonnet-4-20250514"`)) {
		t.Fatalf("Models = %s, missing sonnet", meta.Models)
	}
	if !bytes.Contains(meta.Account, []byte(`"subscriptionType":"max"`)) {
		t.Fatalf("Account = %s, missing subscriptionType", meta.Account)
	}
	if !bytes.Contains(meta.Capabilities, []byte(`"thinking":true`)) {
		t.Fatalf("Capabilities = %s, missing thinking", meta.Capabilities)
	}
	if !bytes.Contains(meta.Raw, []byte(`"pid":1000`)) {
		t.Fatalf("Raw = %s, missing pid", meta.Raw)
	}

	// Mutate returned slices and confirm cached metadata stays immutable.
	origModels := append([]byte(nil), meta.Models...)
	origAccount := append([]byte(nil), meta.Account...)
	origCaps := append([]byte(nil), meta.Capabilities...)
	origRaw := append([]byte(nil), meta.Raw...)

	meta.Models[0] = 'X'
	meta.Account[0] = 'X'
	meta.Capabilities[0] = 'X'
	meta.Raw[0] = 'X'

	meta2, ok := client.InitMetadata()
	if !ok {
		t.Fatal("InitMetadata() second call returned false")
	}
	if !bytes.Equal(meta2.Models, origModels) ||
		!bytes.Equal(meta2.Account, origAccount) ||
		!bytes.Equal(meta2.Capabilities, origCaps) ||
		!bytes.Equal(meta2.Raw, origRaw) {
		t.Fatal("InitMetadata() aliased internal JSON buffers across calls")
	}
}

func TestInitializeEmptyResponseMetadata(t *testing.T) {
	pp := newPipePair()
	defer pp.closePeer()

	go func() {
		sc := bufio.NewScanner(pp.peerR)
		for sc.Scan() {
			var req struct {
				RequestID string `json:"request_id"`
			}
			if err := json.Unmarshal(sc.Bytes(), &req); err != nil {
				return
			}
			b, _ := json.Marshal(map[string]any{
				"type": "control_response",
				"response": map[string]any{
					"subtype":    "success",
					"request_id": req.RequestID,
					"response":   map[string]any{},
				},
			})
			_, _ = fmt.Fprintf(pp.peerW, "%s\n", b)
		}
	}()

	sc, err := claudestream.New().Attach(context.Background(), pp.client, dialect.Callbacks{}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	client := sc.(*claudestream.Client)
	defer func() { _ = client.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	if _, err := client.Initialize(ctx); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	meta, ok := client.InitMetadata()
	if !ok {
		t.Fatal("expected InitMetadata() == true for empty object response")
	}
	if !bytes.Equal(bytes.TrimSpace(meta.Raw), []byte(`{}`)) {
		t.Fatalf("Raw = %s, want {}", meta.Raw)
	}
	if len(meta.Models) != 0 || len(meta.Account) != 0 || len(meta.Capabilities) != 0 {
		t.Fatalf("expected empty optional slices, got %+v", meta)
	}
}
