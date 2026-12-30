package codexapp_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/dialect/codexapp"
	"github.com/xiaolai/ianus-go/pkg/rpc"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func loadFixture(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "..", "..", "tests", "conformance", "testdata", name)) //nolint:gosec // test fixture under repo testdata
	if err != nil {
		t.Fatalf("read fixture %s: %v", name, err)
	}
	return compactJSON(t, b)
}

func compactJSON(t *testing.T, b []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := json.Compact(&buf, b); err != nil {
		t.Fatalf("compact json: %v", err)
	}
	return buf.Bytes()
}

type pipePair struct {
	client dialect.Transport
	peerR  *io.PipeReader
	peerW  *io.PipeWriter
}

func newPipePair() pipePair {
	c2pR, c2pW := io.Pipe()
	p2cR, p2cW := io.Pipe()
	return pipePair{
		client: dialect.Transport{ReadCloser: p2cR, WriteCloser: c2pW},
		peerR:  c2pR,
		peerW:  p2cW,
	}
}

func (p pipePair) closePeer() {
	_ = p.peerR.Close()
	_ = p.peerW.Close()
}

type sinkRecorder struct {
	mu   sync.Mutex
	envs []activity.Envelope
}

func (s *sinkRecorder) Emit(e activity.Envelope) {
	s.mu.Lock()
	s.envs = append(s.envs, e)
	s.mu.Unlock()
}

func (s *sinkRecorder) snapshot() []activity.Envelope {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.envs)
}

func TestBuildLaunchPlan(t *testing.T) {
	d := codexapp.New()
	env := []string{"CODEX_HOME=/tmp/c", "HOME=/tmp/h"}
	plan, err := d.BuildLaunchPlan(dialect.Profile{
		Provider: dialect.ProviderCodex,
		Mode:     state.IsolationIsolated,
		Env:      env,
	}, dialect.LaunchOptions{CWD: "/tmp/work", ExtraFlags: []string{"--strict-config"}})
	if err != nil {
		t.Fatalf("BuildLaunchPlan: %v", err)
	}
	env[0] = "MUTATED=1"
	if plan.Binary != "codex" || plan.Dir != "/tmp/work" {
		t.Fatalf("unexpected plan: %+v", plan)
	}
	if !slices.Equal(plan.Args, []string{"app-server", "--listen", "stdio://", "--strict-config"}) {
		t.Fatalf("unexpected args: %v", plan.Args)
	}
	if plan.Env[0] != "CODEX_HOME=/tmp/c" {
		t.Fatalf("plan env aliased caller slice: %v", plan.Env)
	}
}

func TestGoldenFixturesHandshakeAndUnknownMethod(t *testing.T) {
	initFix := loadFixture(t, "codex_initialize_response.json")
	notifFix := loadFixture(t, "codex_remote_control_notification.json")
	acctFix := loadFixture(t, "codex_account_read_response.json")
	listFix := loadFixture(t, "codex_thread_list_response.json")
	errFix := loadFixture(t, "codex_unknown_method_error.json")
	pp, rec := newPipePair(), &sinkRecorder{}
	defer pp.closePeer()
	sc, err := codexapp.New().Attach(context.Background(), pp.client, dialect.Callbacks{Sink: rec}, dialect.AttachOptions{ServerID: "srv-codex", AccountID: "acc-1"})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer func() { _ = sc.Close() }()
	client := sc.(*codexapp.Client)

	initializedCh := make(chan struct{}, 1)
	go func() {
		scan := bufio.NewScanner(pp.peerR)
		for scan.Scan() {
			var req struct {
				ID     int64  `json:"id"`
				Method string `json:"method"`
			}
			_ = json.Unmarshal(scan.Bytes(), &req)
			switch req.Method {
			case "initialize":
				_, _ = fmt.Fprintf(pp.peerW, "%s\n%s\n", initFix, notifFix)
			case "initialized":
				initializedCh <- struct{}{}
			case "account/read":
				_, _ = fmt.Fprintf(pp.peerW, "%s\n", acctFix)
			case "thread/list":
				_, _ = fmt.Fprintf(pp.peerW, "%s\n", bytes.Replace(listFix, []byte(`"id":2`), []byte(fmt.Sprintf(`"id":%d`, req.ID)), 1))
			case "nonexistent/method":
				_, _ = fmt.Fprintf(pp.peerW, "%s\n", errFix)
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	info, err := client.Initialize(ctx)
	if err != nil || info.CodexHome != "/tmp/ianus-hermetic/codex_home" || info.PlatformOS != "macos" {
		t.Fatalf("Initialize: info=%+v err=%v", info, err)
	}
	select {
	case <-initializedCh:
	case <-ctx.Done():
		t.Fatal("missing initialized notification")
	}
	if acct, err := client.AccountRead(ctx, false); err != nil || !acct.RequiresOpenAIAuth {
		t.Fatalf("AccountRead: acct=%+v err=%v", acct, err)
	}
	if threads, err := client.ListThreads(ctx); err != nil || len(threads.Data) != 0 {
		t.Fatalf("ListThreads: threads=%+v err=%v", threads, err)
	}
	if err := client.Call(ctx, "nonexistent/method", nil, nil); !errors.Is(err, dialect.ErrMethodNotFound) {
		t.Fatalf("unknown method error = %v, want ErrMethodNotFound", err)
	}
	if !slices.ContainsFunc(rec.snapshot(), func(env activity.Envelope) bool {
		return env.Level == activity.LevelL2 && bytes.Contains(env.Raw, []byte("remoteControl/status/changed")) && bytes.Contains(env.Raw, []byte("emittedAtMs"))
	}) {
		t.Fatal("expected remoteControl/status/changed L2 raw frame preserved verbatim")
	}
}

func TestStreamingTurnApprovalsCancelAndSchemaDrift(t *testing.T) {
	pp := newPipePair()
	defer pp.closePeer()
	rec := &sinkRecorder{}
	var firstOut atomic.Int32
	var sawKinds sync.Map

	handler := dialect.ApprovalHandlerFunc(func(_ context.Context, req dialect.ApprovalRequest) (dialect.ApprovalDecision, error) {
		sawKinds.Store(req.Kind, true)
		switch req.NativeRequestID {
		case "rev-cmd":
			return dialect.ApprovalDecision{Kind: dialect.ApprovalAllowOnce}, nil
		case "rev-file":
			return dialect.ApprovalDecision{Kind: dialect.ApprovalDeny, Reason: "no"}, nil
		case "rev-perm":
			return dialect.ApprovalDecision{Kind: dialect.ApprovalAllowSession}, nil
		case "rev-user":
			return dialect.ApprovalDecision{Kind: dialect.ApprovalAllowOnce, Answers: map[string]any{"q1": "yes"}}, nil
		case "rev-tool":
			return dialect.ApprovalDecision{Kind: dialect.ApprovalDeny, Reason: "denied"}, nil
		case "rev-elicit":
			return dialect.ApprovalDecision{Kind: dialect.ApprovalCancel}, nil
		default:
			return dialect.ApprovalDecision{Kind: dialect.ApprovalAllowOnce}, nil
		}
	})

	red := activity.NewRedactor("dyn-codex-secret-999")
	sc, err := codexapp.New().Attach(context.Background(), pp.client, dialect.Callbacks{
		Sink:      rec,
		Approvals: handler,
		OnFirstOutput: func(turnID string) {
			if turnID == "t-1" {
				firstOut.Add(1)
			}
		},
	}, dialect.AttachOptions{Redactor: red})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer func() { _ = sc.Close() }()

	resultsCh := make(chan map[string]json.RawMessage, 1)
	go func() {
		revResults := make(map[string]json.RawMessage)
		scan := bufio.NewScanner(pp.peerR)
		for scan.Scan() {
			var msg struct {
				ID     rpc.ID          `json:"id"`
				Method string          `json:"method"`
				Result json.RawMessage `json:"result"`
				Error  *rpc.RPCError   `json:"error"`
			}
			_ = json.Unmarshal(scan.Bytes(), &msg)
			switch msg.Method {
			case "thread/start":
				_, _ = fmt.Fprintf(pp.peerW, `{"id":%s,"result":{"thread":{"id":"thr-1"}}}`+"\n", msg.ID.String())
			case "turn/start":
				_, _ = fmt.Fprintf(pp.peerW, `{"id":%s,"result":{"turn":{"id":"nt-1","status":"inProgress"}}}`+"\n", msg.ID.String())
				lines := []string{
					`{"method":"turn/started","params":{"threadId":"thr-1","turn":{"id":"nt-1","status":"inProgress"}}}`,
					`{"method":"item/started","params":{"threadId":"thr-1","turnId":"nt-1","item":{"id":"i1","type":"commandExecution"}}}`,
					`{"method":"item/agentMessage/delta","params":{"threadId":"thr-1","turnId":"nt-1","itemId":"m1","delta":"hi dyn-codex-secret-999"}}`,
					`{"method":"item/reasoning/textDelta","params":{"threadId":"thr-1","turnId":"nt-1","itemId":"r1","delta":"think"}}`,
					`{"method":"item/commandExecution/outputDelta","params":{"threadId":"thr-1","turnId":"nt-1","itemId":"i1","delta":"ok"}}`,
					`{"method":"future/unknown/drift","params":{"x":42},"emittedAtMs":123}`,
					`{"method":"item/completed","params":{"threadId":"thr-1","turnId":"nt-1","item":{"id":"i1","type":"commandExecution"}}}`,
					`{"id":"rev-cmd","method":"item/commandExecution/requestApproval","params":{"threadId":"thr-1","turnId":"nt-1","itemId":"i1","startedAtMs":1,"command":"ls"}}`,
					`{"id":"rev-file","method":"item/fileChange/requestApproval","params":{"threadId":"thr-1","turnId":"nt-1","itemId":"i2","startedAtMs":1,"reason":"edit"}}`,
					`{"id":"rev-perm","method":"item/permissions/requestApproval","params":{"threadId":"thr-1","turnId":"nt-1","itemId":"i3","startedAtMs":1,"cwd":"/tmp","permissions":{"net":true}}}`,
					`{"id":"rev-user","method":"item/tool/requestUserInput","params":{"threadId":"thr-1","turnId":"nt-1","itemId":"i4","isBlocking":true,"questions":[]}}`,
					`{"id":"rev-tool","method":"item/tool/call","params":{"threadId":"thr-1","turnId":"nt-1","callId":"c1","tool":"fn","arguments":{}}}`,
					`{"id":"rev-elicit","method":"mcpServer/elicitation/request","params":{"threadId":"thr-1","serverName":"srv","message":"msg"}}`,
					`{"id":"rev-refresh","method":"account/chatgptAuthTokens/refresh","params":{}}`,
					`{"id":"rev-attest","method":"attestation/generate","params":{}}`,
					`{"id":"rev-legacy-patch","method":"applyPatchApproval","params":{"conversationId":"thr-1","callId":"p1","fileChanges":{}}}`,
					`{"id":"rev-legacy-exec","method":"execCommandApproval","params":{"conversationId":"thr-1","callId":"e1","command":["ls"],"cwd":"/tmp","parsedCmd":[]}}`,
					`{"id":"rev-unknown","method":"weird/reverse","params":{}}`,
				}
				for _, l := range lines {
					_, _ = fmt.Fprintf(pp.peerW, "%s\n", l)
				}
			case "turn/interrupt":
				_, _ = fmt.Fprintf(pp.peerW, `{"id":%s,"result":{}}`+"\n", msg.ID.String())
				_, _ = io.WriteString(pp.peerW, `{"method":"turn/completed","params":{"threadId":"thr-1","turn":{"id":"nt-1","status":"interrupted"}}}`+"\n")
			case "":
				if msg.ID.Kind == rpc.IDString {
					if msg.Error != nil {
						revResults[msg.ID.Str], _ = json.Marshal(msg.Error)
					} else {
						revResults[msg.ID.Str] = msg.Result
					}
					if len(revResults) == 11 {
						resultsCh <- revResults
					}
				}
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	nativeID, err := sc.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s-1", CWD: "/tmp"})
	if err != nil || nativeID != "thr-1" {
		t.Fatalf("StartSession: id=%q err=%v", nativeID, err)
	}

	turnDone := make(chan dialect.TurnResult, 1)
	go func() {
		res, terr := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-1", NativeID: nativeID, TurnID: "t-1", Prompt: "go"})
		if terr != nil {
			t.Errorf("StartTurn: %v", terr)
		}
		turnDone <- res
	}()

	revResults := <-resultsCh
	if !bytes.Contains(revResults["rev-cmd"], []byte(`"accept"`)) {
		t.Fatalf("rev-cmd = %s", revResults["rev-cmd"])
	}
	if !bytes.Contains(revResults["rev-file"], []byte(`"decline"`)) {
		t.Fatalf("rev-file = %s", revResults["rev-file"])
	}
	if !bytes.Contains(revResults["rev-perm"], []byte(`"session"`)) {
		t.Fatalf("rev-perm = %s", revResults["rev-perm"])
	}
	if !bytes.Contains(revResults["rev-user"], []byte(`"yes"`)) {
		t.Fatalf("rev-user = %s", revResults["rev-user"])
	}
	if !bytes.Contains(revResults["rev-tool"], []byte(`"denied"`)) {
		t.Fatalf("rev-tool = %s", revResults["rev-tool"])
	}
	if !bytes.Contains(revResults["rev-elicit"], []byte(`"cancel"`)) {
		t.Fatalf("rev-elicit = %s", revResults["rev-elicit"])
	}
	for _, failClosed := range []string{"rev-refresh", "rev-attest", "rev-unknown"} {
		if !bytes.Contains(revResults[failClosed], []byte(`-32601`)) {
			t.Fatalf("%s expected -32601 fail-closed, got %s", failClosed, revResults[failClosed])
		}
	}

	if err := sc.CancelTurn(ctx, nativeID, "t-1"); err != nil {
		t.Fatalf("CancelTurn: %v", err)
	}
	res := <-turnDone
	if res.Status != "cancelled" {
		t.Fatalf("turn status = %q, want cancelled", res.Status)
	}
	if firstOut.Load() != 1 {
		t.Fatalf("OnFirstOutput fired %d times, want 1", firstOut.Load())
	}

	var sawDriftRaw bool
	for _, env := range rec.snapshot() {
		if strings.Contains(string(env.Raw), "dyn-codex-secret-999") || strings.Contains(string(env.Payload), "dyn-codex-secret-999") {
			t.Fatalf("secret leaked in envelope: %+v", env)
		}
		if env.Level == activity.LevelL2 && bytes.Contains(env.Raw, []byte("future/unknown/drift")) {
			sawDriftRaw = true
		}
	}
	if !sawDriftRaw {
		t.Fatal("expected unknown notification preserved in L2 raw")
	}
	for _, k := range []string{"command_exec", "file_change", "permissions", "user_input", "tool_call", "elicitation"} {
		if _, ok := sawKinds.Load(k); !ok {
			t.Fatalf("missing approval kind %q", k)
		}
	}
}

func TestNilApprovalHandlerFailsClosed(t *testing.T) {
	pp := newPipePair()
	defer pp.closePeer()
	sc, err := codexapp.New().Attach(context.Background(), pp.client, dialect.Callbacks{}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer func() { _ = sc.Close() }()

	errCode := make(chan int, 1)
	go func() {
		scan := bufio.NewScanner(pp.peerR)
		for scan.Scan() {
			var msg struct {
				ID    rpc.ID        `json:"id"`
				Error *rpc.RPCError `json:"error"`
			}
			_ = json.Unmarshal(scan.Bytes(), &msg)
			if msg.ID == rpc.IntID(99) && msg.Error != nil {
				errCode <- msg.Error.Code
				return
			}
		}
	}()
	_, _ = io.WriteString(pp.peerW, `{"id":99,"method":"item/commandExecution/requestApproval","params":{"threadId":"t","turnId":"u","itemId":"i","startedAtMs":1}}`+"\n")
	select {
	case code := <-errCode:
		if code != rpc.CodeMethodNotFound {
			t.Fatalf("code = %d, want %d", code, rpc.CodeMethodNotFound)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for fail-closed response")
	}
}
