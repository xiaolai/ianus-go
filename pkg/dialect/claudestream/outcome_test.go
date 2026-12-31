package claudestream_test

import (
	"bufio"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/dialect/claudestream"
	"github.com/xiaolai/ianus-go/pkg/ipc"
)

func runClaudeResultTurn(t *testing.T, subtype string, isError bool, resultText string) dialect.TurnResult {
	t.Helper()
	pp := newPipePair()
	defer pp.closePeer()
	sc, err := claudestream.New().Attach(context.Background(), pp.client, dialect.Callbacks{}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer func() { _ = sc.Close() }()

	go func() {
		scan := bufio.NewScanner(pp.peerR)
		scan.Buffer(make([]byte, 0, 64<<10), 4<<20)
		for scan.Scan() {
			var frame struct {
				Type string `json:"type"`
			}
			if json.Unmarshal(scan.Bytes(), &frame) != nil {
				continue
			}
			if frame.Type == "user" {
				b, _ := json.Marshal(map[string]any{
					"type":        "result",
					"subtype":     subtype,
					"is_error":    isError,
					"stop_reason": "end_turn",
					"result":      resultText,
				})
				_, _ = pp.peerW.Write(append(b, '\n'))
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	nativeID, err := sc.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s-1"})
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	res, err := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-1", NativeID: nativeID, TurnID: "t-1", Prompt: "go"})
	if err != nil {
		t.Fatalf("StartTurn: %v", err)
	}
	return res
}

func TestClaudeStream_OutcomeResultFrame(t *testing.T) {
	okRes := runClaudeResultTurn(t, "success", false, "hello world")
	if okRes.Status != "completed" || okRes.OutputSource != dialect.OutputResultFrame || okRes.Output != "hello world" || okRes.Summary != "hello world" || okRes.OutputBytes != 11 || okRes.OutputTruncated {
		t.Fatalf("okRes = %+v", okRes)
	}

	big := strings.Repeat("c", dialect.MaxOutputBytes-1) + "不" + strings.Repeat("d", 10)
	bigRes := runClaudeResultTurn(t, "success", false, big)
	if bigRes.OutputSource != dialect.OutputResultFrame || bigRes.Summary != big[:dialect.MaxSummaryBytes] || !bigRes.SummaryTruncated || bigRes.OutputBytes != int64(len(big)) || !bigRes.OutputTruncated || !utf8.ValidString(bigRes.Output) || len(bigRes.Output) != dialect.MaxOutputBytes-1 {
		t.Fatalf("bigRes: source=%q sumLen=%d sumTrunc=%v outLen=%d bytes=%d trunc=%v", bigRes.OutputSource, len(bigRes.Summary), bigRes.SummaryTruncated, len(bigRes.Output), bigRes.OutputBytes, bigRes.OutputTruncated)
	}

	failRes := runClaudeResultTurn(t, "error_during_execution", true, "err body")
	if failRes.Status != "failed" || failRes.OutputSource != dialect.OutputNone || failRes.Output != "" || failRes.Summary != "err body" {
		t.Fatalf("failRes = %+v", failRes)
	}
}

func TestClaudeStream_400KiBFitsIPCFrame(t *testing.T) {
	body := strings.Repeat("k", 400<<10)
	res := runClaudeResultTurn(t, "success", false, body)
	if res.Status != "completed" || res.OutputSource != dialect.OutputResultFrame {
		t.Fatalf("status=%q source=%q", res.Status, res.OutputSource)
	}
	if len(res.Summary) != dialect.MaxSummaryBytes || !res.SummaryTruncated || !utf8.ValidString(res.Summary) {
		t.Fatalf("summary len=%d trunc=%v valid=%v, want %d true true", len(res.Summary), res.SummaryTruncated, utf8.ValidString(res.Summary), dialect.MaxSummaryBytes)
	}
	if len(res.Output) != len(body) || res.OutputBytes != int64(len(body)) || res.OutputTruncated {
		t.Fatalf("output len=%d bytes=%d trunc=%v, want %d %d false", len(res.Output), res.OutputBytes, res.OutputTruncated, len(body), len(body))
	}
	frame, err := json.Marshal(ipc.RunTurnResult{
		TurnID:       "t-1",
		SessionID:    "s-1",
		State:        "completed",
		Summary:      res.Summary,
		OutputSource: string(res.OutputSource),
		Result: ipc.RunTurnOutcome{
			Status:           res.Status,
			Summary:          res.Summary,
			SummaryTruncated: res.SummaryTruncated,
			Output:           res.Output,
			OutputSource:     string(res.OutputSource),
			OutputBytes:      res.OutputBytes,
			OutputTruncated:  res.OutputTruncated,
		},
	})
	if err != nil {
		t.Fatalf("marshal ipc.RunTurnResult: %v", err)
	}
	if len(frame) >= ipc.DefaultMaxFrameBytes {
		t.Fatalf("IPC frame size %d >= DefaultMaxFrameBytes %d", len(frame), ipc.DefaultMaxFrameBytes)
	}
}
