package acp_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/dialect/acp"
)

func runACPTurn(t *testing.T, chunks []string, stopReason string) dialect.TurnResult {
	t.Helper()
	pp := newPipePair()
	defer pp.closePeer()
	sc, err := acp.NewAgy().Attach(context.Background(), pp.client, dialect.Callbacks{}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer func() { _ = sc.Close() }()

	go func() {
		scan := bufio.NewScanner(pp.peerR)
		scan.Buffer(make([]byte, 0, 64<<10), 4<<20)
		for scan.Scan() {
			var req struct {
				ID     int64  `json:"id"`
				Method string `json:"method"`
			}
			if json.Unmarshal(scan.Bytes(), &req) != nil {
				continue
			}
			switch req.Method {
			case "session/new":
				_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","id":%d,"result":{"sessionId":"s-acp-1"}}`+"\n", req.ID)
			case "session/prompt":
				for _, ch := range chunks {
					b, _ := json.Marshal(map[string]any{
						"jsonrpc": "2.0",
						"method":  "session/update",
						"params": map[string]any{
							"sessionId": "s-acp-1",
							"update": map[string]any{
								"sessionUpdate": "agent_message_chunk",
								"content":       map[string]any{"type": "text", "text": ch},
							},
						},
					})
					_, _ = pp.peerW.Write(append(b, '\n'))
				}
				_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","id":%d,"result":{"stopReason":%q}}`+"\n", req.ID, stopReason)
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	nativeID, err := sc.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s-1", CWD: "/tmp"})
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	res, err := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-1", NativeID: nativeID, TurnID: "t-1", Prompt: "go"})
	if err != nil {
		t.Fatalf("StartTurn: %v", err)
	}
	return res
}

func TestACP_OutcomeChunkInvarianceAndStopReasons(t *testing.T) {
	prefix := strings.Repeat("x", dialect.MaxSummaryBytes-2)
	full := prefix + "不OK"

	whole := runACPTurn(t, []string{full}, "end_turn")
	split := runACPTurn(t, []string{prefix + "不", "OK"}, "end_turn")

	for name, res := range map[string]dialect.TurnResult{"whole": whole, "split": split} {
		if res.Status != "completed" || res.OutputSource != dialect.OutputDeltaOnly {
			t.Fatalf("%s: status=%q source=%q", name, res.Status, res.OutputSource)
		}
		if res.Summary != prefix || !res.SummaryTruncated {
			t.Fatalf("%s: summary len=%d trunc=%v", name, len(res.Summary), res.SummaryTruncated)
		}
		if res.Output != full || res.OutputBytes != int64(len(full)) || res.OutputTruncated {
			t.Fatalf("%s: output len=%d bytes=%d trunc=%v", name, len(res.Output), res.OutputBytes, res.OutputTruncated)
		}
	}

	big := strings.Repeat("a", dialect.MaxOutputBytes-1) + "不" + strings.Repeat("z", 32)
	bigRes := runACPTurn(t, []string{big[:100000], big[100000:]}, "end_turn")
	if !bigRes.OutputTruncated || bigRes.OutputBytes != int64(len(big)) || !utf8.ValidString(bigRes.Output) || len(bigRes.Output) != dialect.MaxOutputBytes-1 {
		t.Fatalf("bigRes: trunc=%v bytes=%d len=%d valid=%v", bigRes.OutputTruncated, bigRes.OutputBytes, len(bigRes.Output), utf8.ValidString(bigRes.Output))
	}

	for _, sr := range []string{"max_tokens", "max_turn_requests", "refusal"} {
		res := runACPTurn(t, []string{"partial"}, sr)
		if res.Status != sr || res.StopReason != sr || res.OutputSource != dialect.OutputDeltaOnly || res.Output != "partial" || res.OutputBytes != int64(len("partial")) || res.OutputTruncated || res.Summary != "partial" {
			t.Fatalf("stopReason=%s: res=%+v", sr, res)
		}
	}
	emptyRes := runACPTurn(t, nil, "max_tokens")
	if emptyRes.Status != "max_tokens" || emptyRes.OutputSource != dialect.OutputNone || emptyRes.Output != "" || emptyRes.OutputBytes != 0 {
		t.Fatalf("empty max_tokens: res=%+v", emptyRes)
	}
}
