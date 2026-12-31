package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/journal"
	"github.com/xiaolai/ianus-go/pkg/state"
)

const fakeCodexMatrixSrc = `package main

import (
	"bufio"
	"encoding/json"
	"os"
)

func main() {
	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 0, 64<<10), 4<<20)
	write := func(v any) {
		b, _ := json.Marshal(v)
		_, _ = os.Stdout.Write(append(b, '\n'))
	}
	turnNum := 0
	for sc.Scan() {
		var msg struct {
			ID     any    ` + "`json:\"id\"`" + `
			Method string ` + "`json:\"method\"`" + `
			Params struct {
				Input []struct {
					Text string ` + "`json:\"text\"`" + `
				} ` + "`json:\"input\"`" + `
			} ` + "`json:\"params\"`" + `
		}
		if json.Unmarshal(sc.Bytes(), &msg) != nil {
			continue
		}
		switch msg.Method {
		case "initialize":
			write(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{"userAgent": "fake-codex/0.180.0", "codexHome": "/tmp"}})
		case "account/read":
			write(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{"account": map[string]any{"type": "chatgpt", "email": "r@example.com", "planType": "pro"}, "requiresOpenaiAuth": false}})
		case "account/rateLimits/read":
			write(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{"ordinaryUsageAllowed": true, "rateLimits": map[string]any{"primary": map[string]any{"usedPercent": 10, "windowDurationMins": 300}}}})
		case "thread/start":
			write(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{"thread": map[string]any{"id": "thr-1"}}})
		case "turn/start":
			turnNum++
			nt := "trn-" + string(rune('0'+turnNum))
			prompt := ""
			if len(msg.Params.Input) > 0 {
				prompt = msg.Params.Input[0].Text
			}
			write(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{"turn": map[string]any{"id": nt, "status": "inProgress"}}})
			write(map[string]any{"jsonrpc": "2.0", "method": "turn/started", "params": map[string]any{"threadId": "thr-1", "turn": map[string]any{"id": nt, "status": "inProgress"}}})
			switch prompt {
			case "basic_agree":
				write(map[string]any{"jsonrpc": "2.0", "method": "item/agentMessage/delta", "params": map[string]any{"threadId": "thr-1", "turnId": nt, "itemId": "m1", "delta": "basic reviewer"}})
				write(map[string]any{"jsonrpc": "2.0", "method": "item/completed", "params": map[string]any{"threadId": "thr-1", "turnId": nt, "item": map[string]any{"id": "m1", "type": "agentMessage", "phase": "final_answer", "text": "basic reviewer"}}})
			case "basic_conflict":
				write(map[string]any{"jsonrpc": "2.0", "method": "item/agentMessage/delta", "params": map[string]any{"threadId": "thr-1", "turnId": nt, "itemId": "m1", "delta": "basic reviewer"}})
				write(map[string]any{"jsonrpc": "2.0", "method": "item/completed", "params": map[string]any{"threadId": "thr-1", "turnId": nt, "item": map[string]any{"id": "m1", "type": "agentMessage", "phase": "final_answer", "text": "basic other"}}})
			case "only":
				write(map[string]any{"jsonrpc": "2.0", "method": "item/completed", "params": map[string]any{"threadId": "thr-1", "turnId": nt, "item": map[string]any{"id": "m1", "type": "agentMessage", "phase": "final_answer", "text": "only final"}}})
			case "delta_only":
				write(map[string]any{"jsonrpc": "2.0", "method": "item/agentMessage/delta", "params": map[string]any{"threadId": "thr-1", "turnId": nt, "itemId": "m1", "delta": "legacy "}})
				write(map[string]any{"jsonrpc": "2.0", "method": "item/agentMessage/delta", "params": map[string]any{"threadId": "thr-1", "turnId": nt, "itemId": "m1", "delta": "stream"}})
			}
			write(map[string]any{"jsonrpc": "2.0", "method": "turn/completed", "params": map[string]any{"threadId": "thr-1", "turn": map[string]any{"id": nt, "status": "completed"}}})
		}
	}
}
`

func buildFakeCodexMatrix(t *testing.T, ctx context.Context) string {
	t.Helper()
	dir := t.TempDir()
	src := filepath.Join(dir, "main.go")
	if err := os.WriteFile(src, []byte(fakeCodexMatrixSrc), 0o600); err != nil {
		t.Fatalf("write fake source: %v", err)
	}
	bin := filepath.Join(dir, "fake-codex-matrix")
	if goruntime.GOOS == "windows" {
		bin += ".exe"
	}
	cmd := exec.CommandContext(ctx, "go", "build", "-o", bin, src) //nolint:gosec // test helper builds temp fake peer
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	return bin
}

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func TestClassifyTurnOutcome_ContradictionsAndNormalize(t *testing.T) {
	codexID := string(dialect.DialectCodexApp)
	acpID := string(dialect.DialectACP)

	cases := []struct {
		name      string
		dialectID string
		res       dialect.TurnResult
		err       error
		wantEv    state.TurnEvent
		wantCode  string
	}{
		{"codex_max_tokens", codexID, dialect.TurnResult{Status: "max_tokens", Output: "p"}, nil, state.EvTurnFail, "invalid_terminal_status"},
		{"codex_max_turn_requests", codexID, dialect.TurnResult{Status: "max_turn_requests", Output: "p"}, nil, state.EvTurnFail, "invalid_terminal_status"},
		{"codex_refusal", codexID, dialect.TurnResult{Status: "refusal", Output: "p"}, nil, state.EvTurnFail, "invalid_terminal_status"},
		{"codex_completed_bad_stop", codexID, dialect.TurnResult{Status: "completed", StopReason: "inProgress", Output: "p"}, nil, state.EvTurnFail, "invalid_terminal_status"},
		{"codex_completed_empty_stop", codexID, dialect.TurnResult{Status: "completed", StopReason: "", Output: "p"}, nil, state.EvTurnFail, "invalid_terminal_status"},
		{"codex_completed_ok", codexID, dialect.TurnResult{Status: "completed", StopReason: "completed"}, nil, state.EvTurnComplete, ""},
		{"buggy_completed_with_conflict", acpID, dialect.TurnResult{Status: "completed", OutputSource: dialect.OutputConflict, Output: "bad", Summary: "bad"}, nil, state.EvTurnFail, "output_conflict"},
		{"acp_max_tokens_ok", acpID, dialect.TurnResult{Status: "max_tokens"}, nil, state.EvTurnComplete, ""},
		{"unknown_status", acpID, dialect.TurnResult{Status: "weird"}, nil, state.EvTurnFail, "invalid_terminal_status"},
		{"err_client_closed", codexID, dialect.TurnResult{}, dialect.ErrClientClosed, state.EvTurnServerLost, "server_lost"},
		{"err_canceled", codexID, dialect.TurnResult{}, context.Canceled, state.EvTurnInterruptDone, "cancelled"},
		{"err_generic", codexID, dialect.TurnResult{}, errors.New("boom"), state.EvTurnFail, "turn_failed"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ev, code, msg := classifyTurnOutcome(tc.dialectID, tc.res, tc.err)
			if ev != tc.wantEv || code != tc.wantCode {
				t.Fatalf("got (%v, %q, %q), want (%v, %q)", ev, code, msg, tc.wantEv, tc.wantCode)
			}
			norm := normalizeTurnResult(ev, code, msg, tc.res)
			if ev == state.EvTurnFail && tc.res.Status == "completed" {
				if norm.Status != "failed" || norm.ErrorCode != tc.wantCode || norm.Output != "" {
					t.Fatalf("normalize failed to downgrade contradiction: %+v", norm)
				}
				if tc.res.OutputSource == dialect.OutputConflict && norm.Summary != "" {
					t.Fatalf("conflict summary not cleared: %+v", norm)
				}
			}
		})
	}
}

func TestRuntime_RawHashesRedactionAndCrossProcessReplay(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	fakeBin := buildFakeCodexMatrix(t, ctx)
	home := t.TempDir()

	cfg := DefaultConfig()
	cfg.HomeDir = home
	cfg.KillGrace = 200 * time.Millisecond
	cfg.BinaryOverrides = map[account.Provider]string{account.ProviderCodex: fakeBin}

	rt, err := Open(ctx, cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	acct, err := rt.RegisterAccount(ctx, RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "acct-rt-matrix",
			Provider:  account.ProviderCodex,
			Mode:      state.IsolationIsolated,
			AuthState: state.AuthLoggedIn,
		},
	})
	if err != nil {
		t.Fatalf("RegisterAccount: %v", err)
	}
	srv, err := rt.StartServer(ctx, acct.AccountID, ServerOptions{CWD: home})
	if err != nil {
		t.Fatalf("StartServer: %v", err)
	}
	sess, err := rt.OpenSession(ctx, OpenSessionRequest{ServerID: srv.ServerID, CWD: home})
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}

	agreeRes, err := rt.RunTurn(ctx, RunTurnRequest{TurnID: "t-agree", SessionID: sess.SessionID, Principal: "p", RequestID: "r1", Prompt: "basic_agree"})
	if err != nil || agreeRes.State != state.TurnCompleted || agreeRes.Result.OutputSource != dialect.OutputVerified || agreeRes.Result.Output != "basic reviewer" {
		t.Fatalf("agreeRes = (%+v, %v)", agreeRes, err)
	}

	conflictRes, err := rt.RunTurn(ctx, RunTurnRequest{TurnID: "t-conflict", SessionID: sess.SessionID, Principal: "p", RequestID: "r2", Prompt: "basic_conflict"})
	if err != nil || conflictRes.State != state.TurnFailed || conflictRes.Result.Status != "failed" || conflictRes.Result.ErrorCode != "output_conflict" || conflictRes.Result.OutputSource != dialect.OutputConflict || conflictRes.Result.Output != "" || conflictRes.Result.Summary != "" {
		t.Fatalf("conflictRes = (%+v, %v)", conflictRes, err)
	}
	if conflictRes.Result.Conflict == nil ||
		conflictRes.Result.Conflict.DeltaSHA256 != sha256Hex("basic reviewer") ||
		conflictRes.Result.Conflict.ItemSHA256 != sha256Hex("basic other") {
		t.Fatalf("conflict hashes = %+v", conflictRes.Result.Conflict)
	}

	onlyRes, err := rt.RunTurn(ctx, RunTurnRequest{TurnID: "t-only", SessionID: sess.SessionID, Principal: "p", RequestID: "r3", Prompt: "only"})
	if err != nil || onlyRes.State != state.TurnCompleted || onlyRes.Result.OutputSource != dialect.OutputItemCompleted || onlyRes.Result.Output != "only final" {
		t.Fatalf("onlyRes = (%+v, %v)", onlyRes, err)
	}

	deltaRes, err := rt.RunTurn(ctx, RunTurnRequest{TurnID: "t-delta", SessionID: sess.SessionID, Principal: "p", RequestID: "r4", Prompt: "delta_only"})
	if err != nil || deltaRes.State != state.TurnCompleted || deltaRes.Result.OutputSource != dialect.OutputDeltaOnly || deltaRes.Result.Output != "legacy stream" {
		t.Fatalf("deltaRes = (%+v, %v)", deltaRes, err)
	}

	// Seed a synthetic v1.1.0 legacy turn lacking outcome_v.
	var d [32]byte
	if _, err := rt.store.CreateTurn(ctx, journal.TurnRecord{
		TurnID: "t-legacy", SessionID: sess.SessionID, ServerID: srv.ServerID, AccountID: acct.AccountID,
		AccountGeneration: 1, Principal: "p", RequestID: "r-leg", RequestDigest: d, State: uint8(state.TurnCompleted),
	}); err != nil {
		t.Fatalf("CreateTurn legacy: %v", err)
	}
	if _, err := rt.store.CommitActivity(ctx, journal.ActivityRecord{
		ServerID: srv.ServerID, SessionID: sess.SessionID, TurnID: "t-legacy", AccountID: acct.AccountID,
		Provider: "codex", Dialect: "codexapp-v1", Level: uint8(activity.LevelL0), Kind: string(activity.KindTurnCompleted),
		Payload: mustJSON(map[string]any{"state": state.TurnCompleted, "replay_allowed": false}),
	}, nil); err != nil {
		t.Fatalf("CommitActivity legacy: %v", err)
	}

	if err := rt.Close(context.Background()); err != nil {
		t.Fatalf("Close rt: %v", err)
	}

	// Reopen a fresh Runtime instance to prove cross-process L0+L1 replay.
	roCfg := DefaultConfig()
	roCfg.HomeDir = home
	roCfg.ReadOnly = true
	roCfg.SkipStartupReconcile = true
	rt2, err := Open(ctx, roCfg)
	if err != nil {
		t.Fatalf("Open rt2: %v", err)
	}
	defer func() { _ = rt2.Close(context.Background()) }()

	ra, err := rt2.ReconstructTurnOutcome(ctx, "t-agree")
	if err != nil || ra.State != state.TurnCompleted || ra.OutputSource != dialect.OutputVerified || ra.Evidence != ReplayEvidenceComplete || !ra.Redacted {
		t.Fatalf("replay agree = (%+v, %v)", ra, err)
	}
	if strings.Contains(ra.Output, "reviewer") || !strings.Contains(ra.Output, activity.RedactedPlaceholder) {
		t.Fatalf("replay agree expected redacted body, got %q", ra.Output)
	}

	rc, err := rt2.ReconstructTurnOutcome(ctx, "t-conflict")
	if err != nil || rc.State != state.TurnFailed || rc.ErrorCode != "output_conflict" || rc.OutputSource != dialect.OutputConflict || rc.Output != "" || rc.Evidence != ReplayEvidenceComplete {
		t.Fatalf("replay conflict = (%+v, %v)", rc, err)
	}

	ro, err := rt2.ReconstructTurnOutcome(ctx, "t-only")
	if err != nil || ro.OutputSource != dialect.OutputItemCompleted || ro.Output != "only final" || ro.Evidence != ReplayEvidenceComplete {
		t.Fatalf("replay only = (%+v, %v)", ro, err)
	}

	rd, err := rt2.ReconstructTurnOutcome(ctx, "t-delta")
	if err != nil || rd.OutputSource != dialect.OutputDeltaOnly || rd.Output != "legacy stream" || rd.Evidence != ReplayEvidenceComplete {
		t.Fatalf("replay delta_only = (%+v, %v)", rd, err)
	}

	rl, err := rt2.ReconstructTurnOutcome(ctx, "t-legacy")
	if err != nil || rl.Evidence != ReplayEvidenceInsufficient || rl.OutputSource != "" || rl.Output != "" {
		t.Fatalf("replay legacy = (%+v, %v)", rl, err)
	}
}

func TestReconstructTurnOutcome_IgnoresL2AndResultFrameMetadataOnly(t *testing.T) {
	stDone := state.TurnCompleted
	l2Only := []activity.Envelope{
		{
			TurnID: "t-1", SessionID: "s-1", Level: activity.LevelL0, Kind: activity.KindTurnCompleted,
			Payload: mustJSON(map[string]any{"outcome_v": 1, "state": stDone, "status": "completed", "output_source": "verified", "output_item_id": "m1", "output_bytes": 5}),
		},
		{
			TurnID: "t-1", SessionID: "s-1", Level: activity.LevelL2, Kind: activity.KindRawFrame,
			Raw: json.RawMessage(`{"method":"item/completed","params":{"item":{"id":"m1","text":"hello"}}}`),
		},
	}
	got := ReconstructTurnOutcomeFromEnvelopes("t-1", l2Only)
	if got.Evidence != ReplayEvidenceMetadataOnly || got.Output != "" {
		t.Fatalf("L2-only replay = %+v, want metadata_only with empty output", got)
	}

	resFrame := []activity.Envelope{
		{
			TurnID: "t-2", SessionID: "s-1", Level: activity.LevelL0, Kind: activity.KindTurnCompleted,
			Payload: mustJSON(map[string]any{"outcome_v": 1, "state": stDone, "status": "completed", "output_source": "result_frame", "output_bytes": 7}),
		},
	}
	gotRF := ReconstructTurnOutcomeFromEnvelopes("t-2", resFrame)
	if gotRF.Evidence != ReplayEvidenceMetadataOnly || gotRF.Output != "" {
		t.Fatalf("result_frame replay = %+v, want metadata_only", gotRF)
	}
}
