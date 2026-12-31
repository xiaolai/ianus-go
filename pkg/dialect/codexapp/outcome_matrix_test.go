package codexapp_test

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/dialect/codexapp"
	"github.com/xiaolai/ianus-go/pkg/rpc"
)

func shaHex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func runMultiTurn(t *testing.T, turns []func(w io.Writer, threadID, nativeTurnID string)) ([]dialect.TurnResult, []activity.Envelope) {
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
		idx := 0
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
				idx++
				nt := fmt.Sprintf("nt-%d", idx)
				_, _ = fmt.Fprintf(pp.peerW, `{"id":%s,"result":{"turn":{"id":%q,"status":"inProgress"}}}`+"\n", msg.ID.String(), nt)
				_, _ = fmt.Fprintf(pp.peerW, `{"method":"turn/started","params":{"threadId":"thr-1","turn":{"id":%q,"status":"inProgress"}}}`+"\n", nt)
				turns[idx-1](pp.peerW, "thr-1", nt)
			}
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	nativeID, err := sc.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s-1", CWD: "/tmp"})
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	results := make([]dialect.TurnResult, 0, len(turns))
	for i := range turns {
		res, err := sc.StartTurn(ctx, dialect.StartTurnRequest{
			SessionID: "s-1",
			NativeID:  nativeID,
			TurnID:    fmt.Sprintf("t-%d", i+1),
			Prompt:    "p",
		})
		if err != nil {
			t.Fatalf("StartTurn[%d]: %v", i, err)
		}
		results = append(results, res)
	}
	return results, rec.snapshot()
}

func emitDelta(t *testing.T, w io.Writer, threadID, turnID, itemID, delta string) {
	t.Helper()
	emitJSONLine(t, w, map[string]any{
		"method": "item/agentMessage/delta",
		"params": map[string]any{"threadId": threadID, "turnId": turnID, "itemId": itemID, "delta": delta},
	})
}

func emitCompletedItem(t *testing.T, w io.Writer, threadID, turnID, itemID, phase string, text *string) {
	t.Helper()
	item := map[string]any{"id": itemID, "type": "agentMessage"}
	if phase != "" {
		item["phase"] = phase
	}
	if text != nil {
		item["text"] = *text
	}
	emitJSONLine(t, w, map[string]any{
		"method": "item/completed",
		"params": map[string]any{"threadId": threadID, "turnId": turnID, "item": item},
	})
}

func emitTurnDone(t *testing.T, w io.Writer, threadID, turnID, status, errMsg string, includeStatus bool) {
	t.Helper()
	turn := map[string]any{"id": turnID}
	if includeStatus {
		turn["status"] = status
	}
	if errMsg != "" {
		turn["error"] = map[string]any{"message": errMsg}
	}
	emitJSONLine(t, w, map[string]any{
		"method": "turn/completed",
		"params": map[string]any{"threadId": threadID, "turn": turn},
	})
}

func strPtr(s string) *string { return &s }

func TestOutcomeMatrix_ABA_NoPoisoning(t *testing.T) {
	results, envs := runMultiTurn(t, []func(io.Writer, string, string){
		func(w io.Writer, thr, nt string) {
			emitDelta(t, w, thr, nt, "m1", "alpha")
			emitCompletedItem(t, w, thr, nt, "m1", "final_answer", strPtr("alpha"))
			emitTurnDone(t, w, thr, nt, "completed", "", true)
		},
		func(w io.Writer, thr, nt string) {
			emitDelta(t, w, thr, nt, "m1", "streamed")
			emitCompletedItem(t, w, thr, nt, "m1", "final_answer", strPtr("final"))
			emitTurnDone(t, w, thr, nt, "completed", "", true)
		},
		func(w io.Writer, thr, nt string) {
			emitDelta(t, w, thr, nt, "m1", "gamma")
			emitCompletedItem(t, w, thr, nt, "m1", "final_answer", strPtr("gamma"))
			emitTurnDone(t, w, thr, nt, "completed", "", true)
		},
	})
	if results[0].Status != "completed" || results[0].OutputSource != dialect.OutputVerified || results[0].Output != "alpha" || results[0].Summary != "alpha" {
		t.Fatalf("turn A1 = %+v", results[0])
	}
	if results[1].Status != "failed" || results[1].ErrorCode != "output_conflict" || results[1].OutputSource != dialect.OutputConflict || results[1].Output != "" || results[1].Summary != "" || results[1].Conflict == nil {
		t.Fatalf("turn B = %+v", results[1])
	}
	if results[1].Conflict.DeltaSHA256 != shaHex("streamed") || results[1].Conflict.ItemSHA256 != shaHex("final") {
		t.Fatalf("turn B conflict hashes = %+v", results[1].Conflict)
	}
	if results[2].Status != "completed" || results[2].OutputSource != dialect.OutputVerified || results[2].Output != "gamma" || results[2].Conflict != nil {
		t.Fatalf("turn A2 = %+v", results[2])
	}
	// Conflict turn must emit KindTurnFailed even when wire sent status="completed".
	var sawBFailed bool
	for _, env := range envs {
		if env.TurnID == "t-2" && env.Level == activity.LevelL0 && env.Kind == activity.KindTurnFailed {
			sawBFailed = true
		}
	}
	if !sawBFailed {
		t.Fatalf("expected direct dialect L0 KindTurnFailed for conflict turn t-2")
	}
}

func TestOutcomeMatrix_OnlyAndFirstOutput(t *testing.T) {
	pp := newPipePair()
	rec := &sinkRecorder{}
	var firstOut atomic.Int32
	sc, err := codexapp.New().Attach(context.Background(), pp.client, dialect.Callbacks{
		Sink:          rec,
		OnFirstOutput: func(string) { firstOut.Add(1) },
	}, dialect.AttachOptions{})
	if err != nil {
		pp.closePeer()
		t.Fatalf("Attach: %v", err)
	}
	defer func() {
		pp.closePeer()
		_ = sc.Close()
	}()
	const body = "final only body"
	go func() {
		scan := bufio.NewScanner(pp.peerR)
		for scan.Scan() {
			var msg struct {
				ID     rpc.ID `json:"id"`
				Method string `json:"method"`
			}
			_ = json.Unmarshal(scan.Bytes(), &msg)
			switch msg.Method {
			case "thread/start":
				_, _ = fmt.Fprintf(pp.peerW, `{"id":%s,"result":{"thread":{"id":"thr-1"}}}`+"\n", msg.ID.String())
			case "turn/start":
				_, _ = fmt.Fprintf(pp.peerW, `{"id":%s,"result":{"turn":{"id":"nt-1","status":"inProgress"}}}`+"\n", msg.ID.String())
				_, _ = io.WriteString(pp.peerW, `{"method":"turn/started","params":{"threadId":"thr-1","turn":{"id":"nt-1","status":"inProgress"}}}`+"\n")
				emitCompletedItem(t, pp.peerW, "thr-1", "nt-1", "m1", "final_answer", strPtr(body))
				emitTurnDone(t, pp.peerW, "thr-1", "nt-1", "completed", "", true)
			}
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	nativeID, err := sc.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s-1", CWD: "/tmp"})
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	res, err := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-1", NativeID: nativeID, TurnID: "t-1", Prompt: "p"})
	if err != nil {
		t.Fatalf("StartTurn: %v", err)
	}
	if res.Status != "completed" || res.OutputSource != dialect.OutputItemCompleted || res.Output != body || res.Summary != body || res.OutputItemID != "m1" || res.OutputBytes != int64(len(body)) {
		t.Fatalf("only result = %+v", res)
	}
	if firstOut.Load() != 1 {
		t.Fatalf("OnFirstOutput = %d, want 1", firstOut.Load())
	}
	var sawCompleted bool
	for _, env := range rec.snapshot() {
		if env.Kind == activity.KindMessageCompleted {
			sawCompleted = true
			if env.Level != activity.LevelL1 || len(env.Raw) != 0 {
				t.Fatalf("KindMessageCompleted level=%d rawLen=%d", env.Level, len(env.Raw))
			}
		}
	}
	if !sawCompleted {
		t.Fatalf("expected L1 KindMessageCompleted event")
	}
}

func TestOutcomeMatrix_PhasesAndLegacyDeltaOnly(t *testing.T) {
	t.Run("commentary_only", func(t *testing.T) {
		res, _ := runOutcomeTurn(t, func(w io.Writer, thr, nt string) {
			emitDelta(t, w, thr, nt, "m1", "thinking...")
			emitCompletedItem(t, w, thr, nt, "m1", "commentary", strPtr("thinking..."))
			emitTurnDone(t, w, thr, nt, "completed", "", true)
		})
		if res.Output != "" || res.Summary != "" || res.OutputSource != dialect.OutputNone || res.OutputItemID != "" || res.OutputBytes != 0 {
			t.Fatalf("commentary_only = %+v", res)
		}
	})
	t.Run("commentary_conflict_fails_turn", func(t *testing.T) {
		res, envs := runOutcomeTurn(t, func(w io.Writer, thr, nt string) {
			emitDelta(t, w, thr, nt, "m1", "draft A")
			emitCompletedItem(t, w, thr, nt, "m1", "commentary", strPtr("draft B"))
			emitDelta(t, w, thr, nt, "m2", "good final")
			emitCompletedItem(t, w, thr, nt, "m2", "final_answer", strPtr("good final"))
			emitTurnDone(t, w, thr, nt, "completed", "", true)
		})
		if res.Status != "failed" || res.ErrorCode != "output_conflict" || res.OutputSource != dialect.OutputConflict || res.Output != "" || res.Summary != "" {
			t.Fatalf("commentary_conflict = %+v", res)
		}
		if res.Conflict == nil || res.Conflict.ItemID != "m1" {
			t.Fatalf("conflict = %+v, want m1", res.Conflict)
		}
		var sawM1Omitted bool
		for _, env := range envs {
			if env.Kind == activity.KindMessageCompleted {
				var p struct {
					ItemID string  `json:"itemId"`
					Text   *string `json:"text"`
					Source string  `json:"source"`
				}
				_ = json.Unmarshal(env.Payload, &p)
				if p.ItemID == "m1" && p.Source == "conflict" && p.Text == nil {
					sawM1Omitted = true
				}
			}
		}
		if !sawM1Omitted {
			t.Fatalf("expected conflicting m1 L1 message.completed with omitted text")
		}
	})
	t.Run("delta_only_omitted_item_text", func(t *testing.T) {
		res, envs := runOutcomeTurn(t, func(w io.Writer, thr, nt string) {
			emitDelta(t, w, thr, nt, "m1", "legacy delta")
			emitCompletedItem(t, w, thr, nt, "m1", "final_answer", nil)
			emitTurnDone(t, w, thr, nt, "completed", "", true)
		})
		if res.Status != "completed" || res.OutputSource != dialect.OutputDeltaOnly || res.Output != "legacy delta" || res.Summary != "legacy delta" {
			t.Fatalf("delta_only = %+v", res)
		}
		var sawNoText bool
		for _, env := range envs {
			if env.Kind == activity.KindMessageCompleted {
				var p struct {
					TextPresent bool    `json:"text_present"`
					Text        *string `json:"text"`
					Source      string  `json:"source"`
				}
				_ = json.Unmarshal(env.Payload, &p)
				if !p.TextPresent && p.Text == nil && p.Source == "delta_only" {
					sawNoText = true
				}
			}
		}
		if !sawNoText {
			t.Fatalf("expected L1 message.completed with text_present=false, source=delta_only")
		}
	})
	t.Run("two_identical_bodies_ids_preserved", func(t *testing.T) {
		res, envs := runOutcomeTurn(t, func(w io.Writer, thr, nt string) {
			emitDelta(t, w, thr, nt, "m1", "same")
			emitCompletedItem(t, w, thr, nt, "m1", "commentary", strPtr("same"))
			emitDelta(t, w, thr, nt, "m2", "same")
			emitCompletedItem(t, w, thr, nt, "m2", "final_answer", strPtr("same"))
			emitTurnDone(t, w, thr, nt, "completed", "", true)
		})
		if res.OutputSource != dialect.OutputVerified || res.OutputItemID != "m2" || res.Output != "same" {
			t.Fatalf("two identical = %+v", res)
		}
		var compIDs []string
		for _, env := range envs {
			if env.Kind == activity.KindMessageCompleted {
				var p struct {
					ItemID string `json:"itemId"`
				}
				_ = json.Unmarshal(env.Payload, &p)
				compIDs = append(compIDs, p.ItemID)
			}
		}
		if !slices.Equal(compIDs, []string{"m1", "m2"}) {
			t.Fatalf("KindMessageCompleted itemIds = %v, want [m1 m2]", compIDs)
		}
	})
	t.Run("empty_item_id_distinct_from_m1", func(t *testing.T) {
		res, _ := runOutcomeTurn(t, func(w io.Writer, thr, nt string) {
			emitDelta(t, w, thr, nt, "", "unkeyed")
			emitDelta(t, w, thr, nt, "m1", "keyed")
			emitCompletedItem(t, w, thr, nt, "m1", "final_answer", strPtr("keyed"))
			emitTurnDone(t, w, thr, nt, "completed", "", true)
		})
		if res.Status != "completed" || res.OutputSource != dialect.OutputVerified || res.Output != "keyed" || res.OutputItemID != "m1" {
			t.Fatalf("empty vs m1 = %+v", res)
		}
	})
	t.Run("started_phase_cached_and_text_ignored", func(t *testing.T) {
		res, _ := runOutcomeTurn(t, func(w io.Writer, thr, nt string) {
			emitJSONLine(t, w, map[string]any{
				"method": "item/started",
				"params": map[string]any{
					"threadId": thr, "turnId": nt,
					"item": map[string]any{"id": "m1", "type": "agentMessage", "phase": "commentary", "text": "stale started text"},
				},
			})
			emitCompletedItem(t, w, thr, nt, "m1", "", strPtr("final commentary"))
			emitTurnDone(t, w, thr, nt, "completed", "", true)
		})
		if res.Status != "completed" || res.OutputSource != dialect.OutputNone || res.Output != "" {
			t.Fatalf("cached started phase = %+v", res)
		}
	})
}

func TestOutcomeMatrix_WholeSplitAndOver512KiB(t *testing.T) {
	prefix := strings.Repeat("x", dialect.MaxSummaryBytes-2)
	full := prefix + "不OK"

	for _, mode := range []string{"whole", "split"} {
		t.Run(mode, func(t *testing.T) {
			res, _ := runOutcomeTurn(t, func(w io.Writer, thr, nt string) {
				if mode == "whole" {
					emitDelta(t, w, thr, nt, "m1", full)
				} else {
					emitDelta(t, w, thr, nt, "m1", prefix+"不")
					emitDelta(t, w, thr, nt, "m1", "OK")
				}
				emitCompletedItem(t, w, thr, nt, "m1", "final_answer", strPtr(full))
				emitTurnDone(t, w, thr, nt, "completed", "", true)
			})
			if res.Status != "completed" || res.OutputSource != dialect.OutputVerified {
				t.Fatalf("res = %+v", res)
			}
			if res.Summary != prefix || !res.SummaryTruncated {
				t.Fatalf("summary len=%d truncated=%v, want %d true", len(res.Summary), res.SummaryTruncated, len(prefix))
			}
			if res.Output != full || res.OutputBytes != int64(len(full)) || res.OutputTruncated {
				t.Fatalf("output len=%d bytes=%d trunc=%v, want %d false", len(res.Output), res.OutputBytes, res.OutputTruncated, len(full))
			}
		})
	}

	t.Run("over_512kib_verified_without_false_conflict", func(t *testing.T) {
		big := strings.Repeat("a", dialect.MaxOutputBytes-1) + "不" + strings.Repeat("b", 40)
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
					emitDelta(t, pp.peerW, "thr-1", "nt-1", "m1", big[:200000])
					emitDelta(t, pp.peerW, "thr-1", "nt-1", "m1", big[200000:])
					emitCompletedItem(t, pp.peerW, "thr-1", "nt-1", "m1", "final_answer", strPtr(big))
					emitTurnDone(t, pp.peerW, "thr-1", "nt-1", "completed", "", true)
				}
			}
		}()
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		nativeID, err := sc.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s-1", CWD: "/tmp"})
		if err != nil {
			t.Fatalf("StartSession: %v", err)
		}
		res, err := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-1", NativeID: nativeID, TurnID: "t-1", Prompt: "big"})
		if err != nil {
			t.Fatalf("StartTurn: %v", err)
		}
		if res.Status != "completed" || res.OutputSource != dialect.OutputVerified {
			t.Fatalf("big res status=%q source=%q err=%q", res.Status, res.OutputSource, res.Error)
		}
		if res.OutputBytes != int64(len(big)) || !res.OutputTruncated || !utf8.ValidString(res.Output) || len(res.Output) != dialect.MaxOutputBytes-1 {
			t.Fatalf("big output bytes=%d trunc=%v len=%d valid=%v", res.OutputBytes, res.OutputTruncated, len(res.Output), utf8.ValidString(res.Output))
		}
	})
}

func TestOutcomeMatrix_RawRedactionSensitiveStringsAndPostCompletionDelta(t *testing.T) {
	t.Run("basic_reviewer_agree", func(t *testing.T) {
		res, envs := runOutcomeTurn(t, func(w io.Writer, thr, nt string) {
			emitDelta(t, w, thr, nt, "m1", "basic reviewer")
			emitCompletedItem(t, w, thr, nt, "m1", "final_answer", strPtr("basic reviewer"))
			emitTurnDone(t, w, thr, nt, "completed", "", true)
		})
		if res.Status != "completed" || res.OutputSource != dialect.OutputVerified || res.Output != "basic reviewer" {
			t.Fatalf("basic_reviewer_agree = %+v", res)
		}
		for _, env := range envs {
			if env.Kind == activity.KindMessageCompleted && strings.Contains(string(env.Payload), "reviewer") {
				t.Fatalf("L1 KindMessageCompleted did not redact basic reviewer: %s", env.Payload)
			}
		}
	})

	t.Run("basic_reviewer_vs_basic_other_conflict", func(t *testing.T) {
		res, _ := runOutcomeTurn(t, func(w io.Writer, thr, nt string) {
			emitDelta(t, w, thr, nt, "m1", "basic reviewer")
			emitCompletedItem(t, w, thr, nt, "m1", "final_answer", strPtr("basic other"))
			emitTurnDone(t, w, thr, nt, "completed", "", true)
		})
		if res.Status != "failed" || res.ErrorCode != "output_conflict" || res.OutputSource != dialect.OutputConflict {
			t.Fatalf("basic conflict = %+v", res)
		}
		if res.Conflict == nil || res.Conflict.DeltaSHA256 != shaHex("basic reviewer") || res.Conflict.ItemSHA256 != shaHex("basic other") {
			t.Fatalf("conflict = %+v", res.Conflict)
		}
	})

	t.Run("post_completion_delta_conflict", func(t *testing.T) {
		res, _ := runOutcomeTurn(t, func(w io.Writer, thr, nt string) {
			emitDelta(t, w, thr, nt, "m1", "ok")
			emitCompletedItem(t, w, thr, nt, "m1", "final_answer", strPtr("ok"))
			emitDelta(t, w, thr, nt, "m1", "!")
			emitTurnDone(t, w, thr, nt, "completed", "", true)
		})
		if res.Status != "failed" || res.ErrorCode != "output_conflict" || res.OutputSource != dialect.OutputConflict || res.Output != "" {
			t.Fatalf("post-completion delta = %+v", res)
		}
	})
}

func TestOutcomeMatrix_TerminalStatusesAndDraftSummary(t *testing.T) {
	cases := []struct {
		name      string
		status    string
		include   bool
		errMsg    string
		wantStat  string
		wantCode  string
		wantDraft string
	}{
		{"failed", "failed", true, "boom", "failed", "turn_failed", "draft"},
		{"interrupted", "interrupted", true, "", "cancelled", "cancelled", "draft"},
		{"inProgress", "inProgress", true, "", "failed", "invalid_terminal_status", "draft"},
		{"missing", "", false, "", "failed", "invalid_terminal_status", "draft"},
		{"unknown", "weirdState", true, "", "failed", "invalid_terminal_status", "draft"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res, _ := runOutcomeTurn(t, func(w io.Writer, thr, nt string) {
				emitDelta(t, w, thr, nt, "m1", "draft")
				emitTurnDone(t, w, thr, nt, tc.status, tc.errMsg, tc.include)
			})
			if res.Status != tc.wantStat || res.ErrorCode != tc.wantCode {
				t.Fatalf("status=%q code=%q, want %q %q", res.Status, res.ErrorCode, tc.wantStat, tc.wantCode)
			}
			if res.Output != "" || res.OutputSource != dialect.OutputNone || res.OutputBytes != 0 {
				t.Fatalf("non-completed turn leaked output: %+v", res)
			}
			if res.Summary != tc.wantDraft {
				t.Fatalf("draft Summary = %q, want %q", res.Summary, tc.wantDraft)
			}
			if tc.errMsg != "" && res.Error != tc.errMsg {
				t.Fatalf("res.Error = %q, want %q", res.Error, tc.errMsg)
			}
		})
	}
}
