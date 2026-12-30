package testserver_test

import (
	"encoding/json"
	"errors"
	"os/exec"
	"strings"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/xiaolai/ianus-go/internal/testserver"
	"github.com/xiaolai/ianus-go/internal/testutil"
	"github.com/xiaolai/ianus-go/pkg/rpc"
)

func TestMain(m *testing.M) {
	if testserver.MaybeRunHelper() {
		return
	}
	goleak.VerifyTestMain(m)
}

func TestEchoACPHandshake(t *testing.T) {
	env := testutil.HermeticEnv(t)
	srv, err := testserver.Start(testserver.ScenarioEchoACP, env.ChildEnv())
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = srv.Close(500 * time.Millisecond) }()

	fr := rpc.NewFramer(srv.Stdout(), rpc.DefaultMaxFrameBytes, rpc.DefaultMaxJSONDepth)

	if _, err := srv.Stdin().Write([]byte(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1}}` + "\n")); err != nil {
		t.Fatalf("write initialize: %v", err)
	}
	raw, err := fr.ReadFrame()
	if err != nil {
		t.Fatalf("read initialize resp: %v", err)
	}
	if !strings.Contains(string(raw), `"protocolVersion":1`) {
		t.Fatalf("unexpected initialize response: %s", raw)
	}

	if _, err := srv.Stdin().Write([]byte(`{"jsonrpc":"2.0","id":2,"method":"session/new","params":{}}` + "\n")); err != nil {
		t.Fatalf("write session/new: %v", err)
	}
	raw, err = fr.ReadFrame()
	if err != nil {
		t.Fatalf("read session/new resp: %v", err)
	}
	var resp struct {
		Result struct {
			SessionID string `json:"sessionId"`
		} `json:"result"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if resp.Result.SessionID != "sess-test-1" {
		t.Fatalf("sessionId = %q, want sess-test-1", resp.Result.SessionID)
	}
}

func TestOversizedFrameRecovery(t *testing.T) {
	env := testutil.HermeticEnv(t)
	srv, err := testserver.Start(testserver.ScenarioOversizedFrame, env.ChildEnv())
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = srv.Close(500 * time.Millisecond) }()

	fr := rpc.NewFramer(srv.Stdout(), 4096, 16)
	if _, err := fr.ReadFrame(); !errors.Is(err, rpc.ErrFrameTooLarge) {
		t.Fatalf("expected ErrFrameTooLarge, got %v", err)
	}
	raw, err := fr.ReadFrame()
	if err != nil {
		t.Fatalf("expected recovery frame, got %v", err)
	}
	if !strings.Contains(string(raw), `"ok":true`) {
		t.Fatalf("unexpected recovery frame: %s", raw)
	}
}

func TestIgnoreSIGTERMTeardown(t *testing.T) {
	env := testutil.HermeticEnv(t)
	srv, err := testserver.Start(testserver.ScenarioIgnoreSIGTERM, env.ChildEnv())
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	fr := rpc.NewFramer(srv.Stdout(), rpc.DefaultMaxFrameBytes, rpc.DefaultMaxJSONDepth)
	if _, err := fr.ReadFrame(); err != nil {
		t.Fatalf("read ready: %v", err)
	}

	start := time.Now()
	_ = srv.Close(150 * time.Millisecond)
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("Close took too long (%v) on SIGTERM-ignoring child", elapsed)
	}
}

func TestCrashMidTurnExitCode7(t *testing.T) {
	env := testutil.HermeticEnv(t)
	srv, err := testserver.Start(testserver.ScenarioCrashMidTurn, env.ChildEnv())
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	fr := rpc.NewFramer(srv.Stdout(), rpc.DefaultMaxFrameBytes, rpc.DefaultMaxJSONDepth)
	raw, err := fr.ReadFrame()
	if err != nil {
		t.Fatalf("read partial frame: %v", err)
	}
	if !strings.Contains(string(raw), `"delta":"partial"`) {
		t.Fatalf("unexpected partial frame: %s", raw)
	}
	waitErr := srv.Wait()
	var exitErr *exec.ExitError
	if !errors.As(waitErr, &exitErr) || exitErr.ExitCode() != 7 {
		t.Fatalf("Wait() = %v, want exit code 7", waitErr)
	}
}
