//go:build unix

package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/ipc"
	"github.com/xiaolai/ianus-go/pkg/runtime"
	"github.com/xiaolai/ianus-go/pkg/state"
)

const fakeCodexCLISrc = `package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"strings"
)

func main() {
	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 0, 64<<10), 4<<20)
	write := func(v any) {
		b, _ := json.Marshal(v)
		_, _ = os.Stdout.Write(append(b, '\n'))
	}
	thrNum := 0
	n := 0
	for sc.Scan() {
		var msg struct {
			ID     any    ` + "`json:\"id\"`" + `
			Method string ` + "`json:\"method\"`" + `
			Params struct {
				ThreadID string ` + "`json:\"threadId\"`" + `
				Input    []struct {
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
			write(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{"account": map[string]any{"type": "chatgpt", "email": "cli@example.com", "planType": "pro"}, "requiresOpenaiAuth": false}})
		case "account/rateLimits/read":
			write(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{"ordinaryUsageAllowed": true, "rateLimits": map[string]any{"primary": map[string]any{"usedPercent": 5, "windowDurationMins": 300}}}})
		case "thread/start":
			thrNum++
			thrID := fmt.Sprintf("thr-cli-%d-%d", os.Getpid(), thrNum)
			write(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{"thread": map[string]any{"id": thrID}}})
		case "turn/start":
			n++
			thrID := msg.Params.ThreadID
			nt := fmt.Sprintf("nt-%d-%d", os.Getpid(), n)
			scenario := ""
			if len(msg.Params.Input) > 0 {
				scenario = msg.Params.Input[0].Text
			}
			write(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{"turn": map[string]any{"id": nt, "status": "inProgress"}}})
			write(map[string]any{"jsonrpc": "2.0", "method": "turn/started", "params": map[string]any{"threadId": thrID, "turn": map[string]any{"id": nt, "status": "inProgress"}}})
			delta := func(id, d string) {
				write(map[string]any{"jsonrpc": "2.0", "method": "item/agentMessage/delta", "params": map[string]any{"threadId": thrID, "turnId": nt, "itemId": id, "delta": d}})
			}
			done := func(id, phase, text string) {
				write(map[string]any{"jsonrpc": "2.0", "method": "item/completed", "params": map[string]any{"threadId": thrID, "turnId": nt, "item": map[string]any{"id": id, "type": "agentMessage", "phase": phase, "text": text}}})
			}
			prefix := strings.Repeat("x", 65534)
			full := prefix + "不OK"
			status := "completed"
			includeStatus := true
			errMsg := ""
			switch scenario {
			case "agree":
				delta("m1", "agreed body")
				done("m1", "final_answer", "agreed body")
			case "conflict":
				delta("m1", "stream body")
				done("m1", "final_answer", "final body")
			case "only":
				done("m1", "final_answer", "only body")
			case "two":
				delta("m1", "checking")
				done("m1", "commentary", "checking")
				delta("m2", "final answer")
				done("m2", "final_answer", "final answer")
			case "whole":
				delta("m1", full)
				done("m1", "final_answer", full)
			case "split":
				delta("m1", prefix+"不")
				delta("m1", "OK")
				done("m1", "final_answer", full)
			case "inProgress":
				delta("m1", "partial")
				status = "inProgress"
			case "missing":
				delta("m1", "partial")
				includeStatus = false
			case "failed":
				delta("m1", "partial")
				status = "failed"
				errMsg = "peer failed"
			case "interrupted":
				delta("m1", "partial")
				status = "interrupted"
			}
			turn := map[string]any{"id": nt}
			if includeStatus {
				turn["status"] = status
			}
			if errMsg != "" {
				turn["error"] = map[string]any{"message": errMsg}
			}
			write(map[string]any{"jsonrpc": "2.0", "method": "turn/completed", "params": map[string]any{"threadId": thrID, "turn": turn}})
		}
	}
}
`

func buildFakeCodexCLI(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	src := filepath.Join(dir, "main.go")
	if err := os.WriteFile(src, []byte(fakeCodexCLISrc), 0o600); err != nil {
		t.Fatalf("write fake codex cli: %v", err)
	}
	bin := filepath.Join(dir, "fake-codex-cli")
	cmd := exec.Command("go", "build", "-o", bin, src) //nolint:gosec // builds temp test binary
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build fake codex cli: %v\n%s", err, out)
	}
	return bin
}

func TestCLI_Daemon_Replay_OutcomeMatrix(t *testing.T) {
	fakeBin := buildFakeCodexCLI(t)
	full := strings.Repeat("x", 65534) + "不OK"

	scenarios := []struct {
		name         string
		wantState    string
		wantSource   string
		wantCode     string
		wantBody     string
		wantErr      bool
		wantSumTrunc bool
	}{
		{"agree", "completed", "verified", "", "agreed body", false, false},
		{"conflict", "failed", "conflict", "output_conflict", "", true, false},
		{"only", "completed", "item_completed", "", "only body", false, false},
		{"two", "completed", "verified", "", "final answer", false, false},
		{"whole", "completed", "verified", "", full, false, true},
		{"split", "completed", "verified", "", full, false, true},
		{"inProgress", "failed", "none", "invalid_terminal_status", "", true, false},
		{"missing", "failed", "none", "invalid_terminal_status", "", true, false},
		{"failed", "failed", "none", "turn_failed", "", true, false},
		{"interrupted", "cancelled", "none", "cancelled", "", true, false},
	}

	// 1) Standalone CLI text + JSON + replay --outcome + replay --level 2 --json.
	for _, sc := range scenarios {
		t.Run("standalone_"+sc.name, func(t *testing.T) {
			home := t.TempDir()
			var outText, errText bytes.Buffer
			err := runCLI([]string{"run", "--home", home, "--provider", "codex", "--binary", fakeBin, "--cwd", home, sc.name}, &outText, &errText)
			if (err != nil) != sc.wantErr {
				t.Fatalf("text run err=%v wantErr=%v stdout=%q", err, sc.wantErr, outText.String())
			}
			checkTurnOutput(t, outText.String(), sc.wantState, sc.wantSource, sc.wantCode, sc.wantBody, sc.wantSumTrunc)

			var outJSON, errJSON bytes.Buffer
			err = runCLI([]string{"run", "--home", home, "--provider", "codex", "--binary", fakeBin, "--cwd", home, "--json", sc.name}, &outJSON, &errJSON)
			if (err != nil) != sc.wantErr {
				t.Fatalf("json run err=%v wantErr=%v", err, sc.wantErr)
			}
			var rtRes runtime.TurnResult
			if uErr := json.Unmarshal(outJSON.Bytes(), &rtRes); uErr != nil {
				t.Fatalf("unmarshal TurnResult: %v\n%s", uErr, outJSON.String())
			}
			if rtRes.State.String() != sc.wantState || string(rtRes.Result.OutputSource) != sc.wantSource || rtRes.Result.ErrorCode != sc.wantCode || rtRes.Result.Output != sc.wantBody || rtRes.Result.SummaryTruncated != sc.wantSumTrunc {
				t.Fatalf("json TurnResult mismatch: %+v", rtRes)
			}
			if sc.wantState != "completed" && (rtRes.Result.Summary != "" || rtRes.Result.SummaryTruncated) {
				t.Fatalf("non-completed standalone JSON leaked summary: %+v", rtRes.Result)
			}

			// Cross-process replay --outcome (JSON & text).
			var repJSON, repErr bytes.Buffer
			if err := runCLI([]string{"replay", "--home", home, "--turn", rtRes.TurnID, "--outcome", "--json"}, &repJSON, &repErr); err != nil {
				t.Fatalf("replay --outcome --json: %v", err)
			}
			var rec runtime.ReconstructedTurnOutcome
			if err := json.Unmarshal(repJSON.Bytes(), &rec); err != nil {
				t.Fatalf("unmarshal replay outcome: %v", err)
			}
			if rec.State.String() != sc.wantState || string(rec.OutputSource) != sc.wantSource || rec.ErrorCode != sc.wantCode || rec.Output != sc.wantBody || rec.Evidence != runtime.ReplayEvidenceComplete || !rec.Redacted {
				t.Fatalf("replay outcome mismatch: %+v", rec)
			}

			var repText bytes.Buffer
			if err := runCLI([]string{"replay", "--home", home, "--turn", rtRes.TurnID, "--outcome"}, &repText, &repErr); err != nil {
				t.Fatalf("replay --outcome text: %v", err)
			}
			checkTurnOutput(t, repText.String(), sc.wantState, sc.wantSource, sc.wantCode, sc.wantBody, sc.wantSumTrunc)

			// Preserve existing replay --turn <id> --level 2 --json NDJSON envelope format.
			var l2Out bytes.Buffer
			if err := runCLI([]string{"replay", "--home", home, "--turn", rtRes.TurnID, "--level", "2", "--json"}, &l2Out, &repErr); err != nil {
				t.Fatalf("replay --level 2 --json: %v", err)
			}
			firstLine, _, _ := strings.Cut(strings.TrimSpace(l2Out.String()), "\n")
			var env map[string]any
			if err := json.Unmarshal([]byte(firstLine), &env); err != nil || env["seq"] == nil || env["kind"] == nil || env["level"] == nil {
				t.Fatalf("replay --level 2 format broken: %q err=%v", firstLine, err)
			}
		})
	}

	// 2) Daemon IPC text + JSON across all scenarios.
	home := t.TempDir()
	sock := shortDaemonSocket(t)
	cfg := runtime.DefaultConfig()
	cfg.HomeDir = home
	cfg.DBPath = filepath.Join(home, "runtime.db")
	cfg.BinaryOverrides = map[account.Provider]string{account.ProviderCodex: fakeBin}
	cfg.KillGrace = 200 * time.Millisecond

	rt, err := runtime.Open(context.Background(), cfg)
	if err != nil {
		t.Fatalf("runtime.Open: %v", err)
	}
	defer closeRuntime(context.Background(), rt)

	dCtx, dCancel := context.WithCancel(context.Background())
	pr, pw := io.Pipe()
	dDone := make(chan error, 1)
	go func() {
		defer func() { _ = pw.Close() }()
		dDone <- serveDaemon(dCtx, rt, sock, cfg.DBPath, home, state.IsolationIsolated, true, pw)
	}()
	defer func() {
		dCancel()
		if dErr := <-dDone; dErr != nil && !errors.Is(dErr, context.Canceled) {
			t.Errorf("daemon exit: %v", dErr)
		}
	}()
	if _, err := bufio.NewReader(pr).ReadString('\n'); err != nil {
		t.Fatalf("daemon ready: %v", err)
	}

	for _, sc := range scenarios {
		t.Run("daemon_"+sc.name, func(t *testing.T) {
			var outText, errText bytes.Buffer
			err := runCLI([]string{"run", "--socket", sock, "--home", home, "--provider", "codex", "--cwd", home, sc.name}, &outText, &errText)
			if (err != nil) != sc.wantErr {
				t.Fatalf("daemon text err=%v wantErr=%v stdout=%q", err, sc.wantErr, outText.String())
			}
			checkTurnOutput(t, outText.String(), sc.wantState, sc.wantSource, sc.wantCode, sc.wantBody, sc.wantSumTrunc)

			var outJSON, errJSON bytes.Buffer
			err = runCLI([]string{"run", "--socket", sock, "--home", home, "--provider", "codex", "--cwd", home, "--json", sc.name}, &outJSON, &errJSON)
			if (err != nil) != sc.wantErr {
				t.Fatalf("daemon json err=%v wantErr=%v", err, sc.wantErr)
			}
			var ipcRes ipc.RunTurnResult
			if uErr := json.Unmarshal(outJSON.Bytes(), &ipcRes); uErr != nil {
				t.Fatalf("unmarshal ipc.RunTurnResult: %v\n%s", uErr, outJSON.String())
			}
			if ipcRes.State != sc.wantState || ipcRes.OutputSource != sc.wantSource || ipcRes.ErrorCode != sc.wantCode || ipcRes.Result.Output != sc.wantBody || ipcRes.Result.OutputSource != sc.wantSource || ipcRes.Result.ErrorCode != sc.wantCode || ipcRes.Result.SummaryTruncated != sc.wantSumTrunc {
				t.Fatalf("daemon RunTurnResult mismatch: %+v", ipcRes)
			}
			if sc.name == "conflict" && (ipcRes.Summary != "" || ipcRes.Result.Summary != "" || ipcRes.Result.Conflict == nil) {
				t.Fatalf("daemon conflict leaked summary or omitted conflict: %+v", ipcRes)
			}
			if sc.wantState != "completed" && (ipcRes.Summary != "" || ipcRes.Result.Summary != "" || ipcRes.Result.SummaryTruncated) {
				t.Fatalf("non-completed daemon JSON leaked summary: %+v", ipcRes)
			}
		})
	}

	// 3) Daemon IPC deduplicated retries must preserve provenance and exact output.
	t.Run("daemon_dedup_provenance", func(t *testing.T) {
		cliCtx, cliCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cliCancel()
		cli, err := ipc.Dial(cliCtx, sock)
		if err != nil {
			t.Fatalf("ipc.Dial: %v", err)
		}
		defer func() { _ = cli.Close() }()
		for _, tc := range []struct {
			reqID      string
			prompt     string
			wantSource string
			wantItemID string
			wantBody   string
		}{
			{"dedup-two", "two", "verified", "m2", "final answer"},
			{"dedup-only", "only", "item_completed", "m1", "only body"},
		} {
			first, err := cli.RunTurn(cliCtx, ipc.RunTurnRequest{
				Provider: "codex", CWD: home, Principal: "p", RequestID: tc.reqID, Prompt: tc.prompt,
			})
			if err != nil {
				t.Fatalf("%s first: %v", tc.prompt, err)
			}
			dup, err := cli.RunTurn(cliCtx, ipc.RunTurnRequest{
				SessionID: first.SessionID, Principal: "p", RequestID: tc.reqID, Prompt: tc.prompt,
			})
			if err != nil {
				t.Fatalf("%s dup: %v", tc.prompt, err)
			}
			if !dup.Deduplicated || dup.TurnID != first.TurnID || dup.State != "completed" ||
				dup.OutputSource != tc.wantSource || dup.Result.OutputSource != tc.wantSource ||
				dup.Result.OutputItemID != tc.wantItemID || dup.Result.Output != tc.wantBody ||
				dup.Summary != tc.wantBody || dup.Result.Summary != tc.wantBody {
				t.Fatalf("%s dup mismatch: %+v (first=%+v)", tc.prompt, dup, first)
			}
		}
	})
}

func checkTurnOutput(t *testing.T, stdout, wantState, wantSource, wantCode, wantBody string, wantSumTrunc bool) {
	t.Helper()
	hdr, rest, _ := strings.Cut(stdout, "\n")
	if !strings.Contains(hdr, "state="+wantState) {
		t.Fatalf("header %q missing state=%s", hdr, wantState)
	}
	if !strings.Contains(hdr, "source="+wantSource) {
		t.Fatalf("header %q missing source=%s", hdr, wantSource)
	}
	if wantCode != "" && !strings.Contains(hdr, "error_code="+wantCode) {
		t.Fatalf("header %q missing error_code=%s", hdr, wantCode)
	}
	if wantSumTrunc && !strings.Contains(hdr, "summary_truncated=true") {
		t.Fatalf("header %q missing summary_truncated=true", hdr)
	}
	body := strings.TrimSuffix(rest, "\n")
	if body != wantBody {
		t.Fatalf("body len=%d != want len=%d (got %q, want %q)", len(body), len(wantBody), shortPrefix(body), shortPrefix(wantBody))
	}
}

func shortPrefix(s string) string {
	if len(s) > 40 {
		return s[:40] + "..."
	}
	return s
}
