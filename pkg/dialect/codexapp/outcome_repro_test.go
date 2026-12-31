package codexapp_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/dialect/codexapp"
	"github.com/xiaolai/ianus-go/pkg/rpc"
)

func runOutcomeTurn(t *testing.T, emit func(w io.Writer, threadID, nativeTurnID string)) (dialect.TurnResult, []activity.Envelope) {
	t.Helper()

	pp := newPipePair()
	rec := &sinkRecorder{}
	sc, err := codexapp.New().Attach(context.Background(), pp.client, dialect.Callbacks{Sink: rec}, dialect.AttachOptions{})
	if err != nil {
		pp.closePeer()
		t.Fatalf("Attach: %v", err)
	}

	peerDone := make(chan struct{})
	defer func() {
		pp.closePeer()
		_ = sc.Close()
		<-peerDone
	}()

	go func() {
		defer close(peerDone)
		scan := bufio.NewScanner(pp.peerR)
		scan.Buffer(make([]byte, 0, 64<<10), 4<<20)
		for scan.Scan() {
			var msg struct {
				ID     rpc.ID `json:"id"`
				Method string `json:"method"`
			}
			if json.Unmarshal(scan.Bytes(), &msg) != nil {
				continue
			}
			switch msg.Method {
			case "thread/start":
				_, _ = fmt.Fprintf(pp.peerW, `{"id":%s,"result":{"thread":{"id":"thr-1"}}}`+"\n", msg.ID.String())
			case "turn/start":
				_, _ = fmt.Fprintf(pp.peerW, `{"id":%s,"result":{"turn":{"id":"nt-1","status":"inProgress"}}}`+"\n", msg.ID.String())
				_, _ = io.WriteString(pp.peerW, `{"method":"turn/started","params":{"threadId":"thr-1","turn":{"id":"nt-1","status":"inProgress"}}}`+"\n")
				emit(pp.peerW, "thr-1", "nt-1")
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	nativeID, err := sc.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s-1", CWD: "/tmp"})
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	res, err := sc.StartTurn(ctx, dialect.StartTurnRequest{
		SessionID: "s-1",
		NativeID:  nativeID,
		TurnID:    "t-1",
		Prompt:    "review",
	})
	if err != nil {
		t.Fatalf("StartTurn: %v", err)
	}
	return res, rec.snapshot()
}

func emitJSONLine(t *testing.T, w io.Writer, v any) {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	_, _ = w.Write(append(b, '\n'))
}

func TestOutcomeRepro_TerminalStatus(t *testing.T) {
	t.Run("inProgress", func(t *testing.T) {
		res, _ := runOutcomeTurn(t, func(w io.Writer, threadID, nativeTurnID string) {
			emitJSONLine(t, w, map[string]any{
				"method": "turn/completed",
				"params": map[string]any{
					"threadId": threadID,
					"turn": map[string]any{
						"id":     nativeTurnID,
						"status": "inProgress",
					},
				},
			})
		})
		if res.Status == "completed" || res.Status != "failed" {
			t.Fatalf("res.Status = %q, want %q (not completed)", res.Status, "failed")
		}
	})

	t.Run("omitted_status", func(t *testing.T) {
		res, _ := runOutcomeTurn(t, func(w io.Writer, threadID, nativeTurnID string) {
			emitJSONLine(t, w, map[string]any{
				"method": "turn/completed",
				"params": map[string]any{
					"threadId": threadID,
					"turn": map[string]any{
						"id": nativeTurnID,
					},
				},
			})
		})
		if res.Status == "completed" || res.Status != "failed" {
			t.Fatalf("res.Status = %q, want %q (not completed)", res.Status, "failed")
		}
	})
}

func TestOutcomeRepro_ConflictOnlyAndTwo(t *testing.T) {
	const finalText = "CHANGES_REQUESTED: Add the reviewer name."

	t.Run("conflict", func(t *testing.T) {
		res, _ := runOutcomeTurn(t, func(w io.Writer, threadID, nativeTurnID string) {
			emitJSONLine(t, w, map[string]any{
				"method": "item/agentMessage/delta",
				"params": map[string]any{
					"threadId": threadID,
					"turnId":   nativeTurnID,
					"itemId":   "m1",
					"delta":    "PASS: Reviewer named.",
				},
			})
			emitJSONLine(t, w, map[string]any{
				"method": "item/completed",
				"params": map[string]any{
					"threadId": threadID,
					"turnId":   nativeTurnID,
					"item": map[string]any{
						"id":    "m1",
						"type":  "agentMessage",
						"phase": "final_answer",
						"text":  finalText,
					},
				},
			})
			emitJSONLine(t, w, map[string]any{
				"method": "turn/completed",
				"params": map[string]any{
					"threadId": threadID,
					"turn": map[string]any{
						"id":     nativeTurnID,
						"status": "completed",
					},
				},
			})
		})
		if res.Status != "failed" {
			t.Errorf("res.Status = %q, want %q", res.Status, "failed")
		}
		if strings.Contains(res.Summary, "PASS") {
			t.Errorf("res.Summary = %q, must not contain %q", res.Summary, "PASS")
		}
	})

	t.Run("only", func(t *testing.T) {
		res, _ := runOutcomeTurn(t, func(w io.Writer, threadID, nativeTurnID string) {
			emitJSONLine(t, w, map[string]any{
				"method": "item/completed",
				"params": map[string]any{
					"threadId": threadID,
					"turnId":   nativeTurnID,
					"item": map[string]any{
						"id":    "m1",
						"type":  "agentMessage",
						"phase": "final_answer",
						"text":  finalText,
					},
				},
			})
			emitJSONLine(t, w, map[string]any{
				"method": "turn/completed",
				"params": map[string]any{
					"threadId": threadID,
					"turn": map[string]any{
						"id":     nativeTurnID,
						"status": "completed",
					},
				},
			})
		})
		if res.Summary != finalText {
			t.Fatalf("res.Summary = %q, want %q", res.Summary, finalText)
		}
	})

	t.Run("two", func(t *testing.T) {
		res, _ := runOutcomeTurn(t, func(w io.Writer, threadID, nativeTurnID string) {
			emitJSONLine(t, w, map[string]any{
				"method": "item/agentMessage/delta",
				"params": map[string]any{
					"threadId": threadID,
					"turnId":   nativeTurnID,
					"itemId":   "m1",
					"delta":    "Checking.",
				},
			})
			emitJSONLine(t, w, map[string]any{
				"method": "item/completed",
				"params": map[string]any{
					"threadId": threadID,
					"turnId":   nativeTurnID,
					"item": map[string]any{
						"id":    "m1",
						"type":  "agentMessage",
						"phase": "commentary",
						"text":  "Checking.",
					},
				},
			})
			emitJSONLine(t, w, map[string]any{
				"method": "item/agentMessage/delta",
				"params": map[string]any{
					"threadId": threadID,
					"turnId":   nativeTurnID,
					"itemId":   "m2",
					"delta":    finalText,
				},
			})
			emitJSONLine(t, w, map[string]any{
				"method": "item/completed",
				"params": map[string]any{
					"threadId": threadID,
					"turnId":   nativeTurnID,
					"item": map[string]any{
						"id":    "m2",
						"type":  "agentMessage",
						"phase": "final_answer",
						"text":  finalText,
					},
				},
			})
			emitJSONLine(t, w, map[string]any{
				"method": "turn/completed",
				"params": map[string]any{
					"threadId": threadID,
					"turn": map[string]any{
						"id":     nativeTurnID,
						"status": "completed",
					},
				},
			})
		})
		if res.Summary != finalText {
			t.Fatalf("res.Summary = %q, want %q", res.Summary, finalText)
		}
	})
}

func TestOutcomeRepro_UTF8ChunkInvariance(t *testing.T) {
	want := strings.Repeat("x", 65534)

	wholeRes, _ := runOutcomeTurn(t, func(w io.Writer, threadID, nativeTurnID string) {
		emitJSONLine(t, w, map[string]any{
			"method": "item/agentMessage/delta",
			"params": map[string]any{
				"threadId": threadID,
				"turnId":   nativeTurnID,
				"itemId":   "m1",
				"delta":    want + "不OK",
			},
		})
		emitJSONLine(t, w, map[string]any{
			"method": "turn/completed",
			"params": map[string]any{
				"threadId": threadID,
				"turn": map[string]any{
					"id":     nativeTurnID,
					"status": "completed",
				},
			},
		})
	})

	splitRes, _ := runOutcomeTurn(t, func(w io.Writer, threadID, nativeTurnID string) {
		for _, chunk := range []string{want + "不", "OK"} {
			emitJSONLine(t, w, map[string]any{
				"method": "item/agentMessage/delta",
				"params": map[string]any{
					"threadId": threadID,
					"turnId":   nativeTurnID,
					"itemId":   "m1",
					"delta":    chunk,
				},
			})
		}
		emitJSONLine(t, w, map[string]any{
			"method": "turn/completed",
			"params": map[string]any{
				"threadId": threadID,
				"turn": map[string]any{
					"id":     nativeTurnID,
					"status": "completed",
				},
			},
		})
	})

	if len(wholeRes.Summary) != 65534 || !utf8.ValidString(wholeRes.Summary) || wholeRes.Summary != want {
		t.Fatalf("whole summary len=%d validUTF8=%v match=%v", len(wholeRes.Summary), utf8.ValidString(wholeRes.Summary), wholeRes.Summary == want)
	}
	if len(splitRes.Summary) != 65534 || !utf8.ValidString(splitRes.Summary) || splitRes.Summary != want {
		t.Fatalf("split summary len=%d validUTF8=%v match=%v", len(splitRes.Summary), utf8.ValidString(splitRes.Summary), splitRes.Summary == want)
	}
	if wholeRes.Summary != splitRes.Summary {
		t.Fatalf("whole (len=%d) != split (len=%d)", len(wholeRes.Summary), len(splitRes.Summary))
	}
}

func TestOutcomeRepro_MutantKillers(t *testing.T) {
	const want = "CHANGES_REQUESTED: Add the reviewer name."

	t.Run("pieces_with_item_completed", func(t *testing.T) {
		res, _ := runOutcomeTurn(t, func(w io.Writer, threadID, nativeTurnID string) {
			for _, chunk := range []string{"CHANGES_REQUESTED: ", "Add the reviewer name."} {
				emitJSONLine(t, w, map[string]any{
					"method": "item/agentMessage/delta",
					"params": map[string]any{
						"threadId": threadID,
						"turnId":   nativeTurnID,
						"itemId":   "m1",
						"delta":    chunk,
					},
				})
			}
			emitJSONLine(t, w, map[string]any{
				"method": "item/completed",
				"params": map[string]any{
					"threadId": threadID,
					"turnId":   nativeTurnID,
					"item": map[string]any{
						"id":    "m1",
						"type":  "agentMessage",
						"phase": "final_answer",
						"text":  want,
					},
				},
			})
			emitJSONLine(t, w, map[string]any{
				"method": "turn/completed",
				"params": map[string]any{
					"threadId": threadID,
					"turn": map[string]any{
						"id":     nativeTurnID,
						"status": "completed",
					},
				},
			})
		})
		if res.Summary != want {
			t.Fatalf("res.Summary = %q, want %q", res.Summary, want)
		}
	})

	t.Run("pieces_without_item_completed", func(t *testing.T) {
		res, _ := runOutcomeTurn(t, func(w io.Writer, threadID, nativeTurnID string) {
			for _, chunk := range []string{"CHANGES_REQUESTED: ", "Add the reviewer name."} {
				emitJSONLine(t, w, map[string]any{
					"method": "item/agentMessage/delta",
					"params": map[string]any{
						"threadId": threadID,
						"turnId":   nativeTurnID,
						"itemId":   "m1",
						"delta":    chunk,
					},
				})
			}
			emitJSONLine(t, w, map[string]any{
				"method": "turn/completed",
				"params": map[string]any{
					"threadId": threadID,
					"turn": map[string]any{
						"id":     nativeTurnID,
						"status": "completed",
					},
				},
			})
		})
		if res.Summary != want {
			t.Fatalf("res.Summary = %q, want %q", res.Summary, want)
		}
	})

	t.Run("two_identical_body_item_ids", func(t *testing.T) {
		_, envs := runOutcomeTurn(t, func(w io.Writer, threadID, nativeTurnID string) {
			emitJSONLine(t, w, map[string]any{
				"method": "item/agentMessage/delta",
				"params": map[string]any{
					"threadId": threadID,
					"turnId":   nativeTurnID,
					"itemId":   "m1",
					"delta":    "same body",
				},
			})
			emitJSONLine(t, w, map[string]any{
				"method": "item/completed",
				"params": map[string]any{
					"threadId": threadID,
					"turnId":   nativeTurnID,
					"item": map[string]any{
						"id":    "m1",
						"type":  "agentMessage",
						"phase": "commentary",
						"text":  "same body",
					},
				},
			})
			emitJSONLine(t, w, map[string]any{
				"method": "item/agentMessage/delta",
				"params": map[string]any{
					"threadId": threadID,
					"turnId":   nativeTurnID,
					"itemId":   "m2",
					"delta":    "same body",
				},
			})
			emitJSONLine(t, w, map[string]any{
				"method": "item/completed",
				"params": map[string]any{
					"threadId": threadID,
					"turnId":   nativeTurnID,
					"item": map[string]any{
						"id":    "m2",
						"type":  "agentMessage",
						"phase": "final_answer",
						"text":  "same body",
					},
				},
			})
			emitJSONLine(t, w, map[string]any{
				"method": "turn/completed",
				"params": map[string]any{
					"threadId": threadID,
					"turn": map[string]any{
						"id":     nativeTurnID,
						"status": "completed",
					},
				},
			})
		})

		var itemIDs []string
		for _, env := range envs {
			if env.Level != activity.LevelL1 || env.Kind != activity.KindMessageDelta {
				continue
			}
			var p struct {
				ItemID string `json:"itemId"`
			}
			if err := json.Unmarshal(env.Payload, &p); err != nil {
				t.Fatalf("unmarshal delta payload %s: %v", env.Payload, err)
			}
			itemIDs = append(itemIDs, p.ItemID)
		}
		wantIDs := []string{"m1", "m2"}
		if !slices.Equal(itemIDs, wantIDs) {
			t.Fatalf("L1 KindMessageDelta itemIds = %v, want %v", itemIDs, wantIDs)
		}
	})
}
