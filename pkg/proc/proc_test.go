package proc_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/xiaolai/ianus-go/internal/testserver"
	"github.com/xiaolai/ianus-go/internal/testutil"
	"github.com/xiaolai/ianus-go/pkg/proc"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func TestMain(m *testing.M) {
	if testserver.MaybeRunHelper() {
		return
	}
	goleak.VerifyTestMain(m)
}

func testKey(scope string) proc.ServerKey {
	return proc.ServerKey{
		Dialect:        "acp-v1",
		Provider:       "agy",
		AccountID:      "acct-test",
		IsolationScope: scope,
	}
}

func testServerSpec(t *testing.T, env testutil.Env, scenario testserver.Scenario) proc.LaunchSpec {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("resolve executable: %v", err)
	}
	return proc.LaunchSpec{
		Binary: exe,
		Env: env.ChildEnv(
			testserver.EnvMode+"=1",
			testserver.EnvScenario+"="+string(scenario),
		),
	}
}

func TestPoolWarmReuseAcrossTurns(t *testing.T) {
	env := testutil.HermeticEnv(t)
	clk := state.NewFakeClock(time.Unix(1700000000, 0))
	pool := proc.NewPool(proc.PoolConfig{Clock: clk, KillGrace: 200 * time.Millisecond})
	t.Cleanup(func() { _ = pool.StopAll(context.Background()) })

	key := testKey("isolated:acct-test")
	spec := testServerSpec(t, env, testserver.ScenarioEchoACP)

	srv1, reused1, err := pool.Acquire(context.Background(), key, spec)
	if err != nil {
		t.Fatalf("first Acquire: %v", err)
	}
	if reused1 {
		t.Fatalf("first Acquire unexpectedly reused")
	}
	if srv1.Identity().PID <= 0 {
		t.Fatalf("expected positive PID, got %+v", srv1.Identity())
	}
	if srv1.State() != state.ServerReady {
		t.Fatalf("expected ServerReady, got %v", srv1.State())
	}

	// Send two JSON-RPC requests across two "turns" on the exact same warm server.
	r := bufio.NewReader(srv1.Stdout())
	for i, method := range []string{"initialize", "session/new"} {
		req := fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":%q}`+"\n", i+1, method)
		if _, err := srv1.Stdin().Write([]byte(req)); err != nil {
			t.Fatalf("write %s: %v", method, err)
		}
		line, err := r.ReadString('\n')
		if err != nil {
			t.Fatalf("read %s: %v", method, err)
		}
		var resp struct {
			ID int `json:"id"`
		}
		if err := json.Unmarshal([]byte(line), &resp); err != nil || resp.ID != i+1 {
			t.Fatalf("bad response for %s: %q (%v)", method, line, err)
		}
	}

	srv2, reused2, err := pool.Acquire(context.Background(), key, spec)
	if err != nil {
		t.Fatalf("second Acquire: %v", err)
	}
	if !reused2 {
		t.Fatalf("expected second Acquire to reuse warm server")
	}
	if srv2 != srv1 || srv2.ID() != srv1.ID() || srv2.Identity().PID != srv1.Identity().PID {
		t.Fatalf("warm reuse mismatch: srv1=%s(pid=%d) srv2=%s(pid=%d)",
			srv1.ID(), srv1.Identity().PID, srv2.ID(), srv2.Identity().PID)
	}
	if got, ok := pool.Get(key); !ok || got != srv1 {
		t.Fatalf("Get returned ok=%v got=%v", ok, got)
	}
	if snaps := pool.List(); len(snaps) != 1 || snaps[0].Identity.PID != srv1.Identity().PID {
		t.Fatalf("unexpected List snapshots: %+v", snaps)
	}
	if err := pool.Stop(context.Background(), key); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestPoolConcurrentAcquireDeduplicatesSpawn(t *testing.T) {
	env := testutil.HermeticEnv(t)
	var readyTransitions atomic.Int64
	pool := proc.NewPool(proc.PoolConfig{
		KillGrace: 200 * time.Millisecond,
		OnState: func(_ string, _ proc.ServerKey, dec state.ServerDecision, _ error) {
			if dec.Valid && dec.NextState == state.ServerReady {
				readyTransitions.Add(1)
			}
		},
	})
	t.Cleanup(func() { _ = pool.StopAll(context.Background()) })

	key := testKey("isolated:concurrent")
	spec := testServerSpec(t, env, testserver.ScenarioEchoACP)

	const n = 16
	pids := make([]int, n)
	reused := make([]bool, n)
	errs := make([]error, n)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			srv, r, err := pool.Acquire(context.Background(), key, spec)
			errs[idx] = err
			if err == nil {
				pids[idx] = srv.Identity().PID
				reused[idx] = r
			}
		}(i)
	}
	close(start)
	wg.Wait()

	freshCount := 0
	var firstPID int
	for i := range n {
		if errs[i] != nil {
			t.Fatalf("goroutine %d failed: %v", i, errs[i])
		}
		if i == 0 {
			firstPID = pids[i]
		} else if pids[i] != firstPID {
			t.Fatalf("spawn was not deduplicated: pid[0]=%d pid[%d]=%d", firstPID, i, pids[i])
		}
		if !reused[i] {
			freshCount++
		}
	}
	if freshCount != 1 {
		t.Fatalf("expected exactly 1 fresh spawn, got %d", freshCount)
	}
	if got := readyTransitions.Load(); got != 1 {
		t.Fatalf("expected 1 ServerReady transition, got %d", got)
	}
}

func TestPoolScrubbedEnvNeverInheritsParent(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell test requires unix")
	}
	t.Setenv("IANUS_PARENT_CANARY", "super-secret-parent-value")
	env := testutil.HermeticEnv(t)
	pool := proc.NewPool(proc.PoolConfig{KillGrace: 200 * time.Millisecond})
	t.Cleanup(func() { _ = pool.StopAll(context.Background()) })

	// Explicitly nil Env must launch with an empty env (never os.Environ()).
	key := testKey("isolated:nil-env")
	srv, _, err := pool.Acquire(context.Background(), key, proc.LaunchSpec{
		Binary: "/bin/sh",
		Args:   []string{"-c", "env"},
		Dir:    env.TmpDir,
		Env:    nil,
	})
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	var out bytes.Buffer
	_, _ = out.ReadFrom(srv.Stdout())
	<-srv.Done()
	if strings.Contains(out.String(), "IANUS_PARENT_CANARY") || strings.Contains(out.String(), "super-secret-parent-value") {
		t.Fatalf("child inherited parent env: %q", out.String())
	}
	if err := pool.Stop(context.Background(), key); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestPoolStopKillsIgnoreSIGTERMTestserver(t *testing.T) {
	env := testutil.HermeticEnv(t)
	pool := proc.NewPool(proc.PoolConfig{KillGrace: 150 * time.Millisecond})
	t.Cleanup(func() { _ = pool.StopAll(context.Background()) })

	key := testKey("isolated:ignore-term")
	srv, _, err := pool.Acquire(context.Background(), key, testServerSpec(t, env, testserver.ScenarioIgnoreSIGTERM))
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	ident := srv.Identity()
	// Wait until helper announces readiness so SIGTERM handler is installed.
	line, err := bufio.NewReader(srv.Stdout()).ReadString('\n')
	if err != nil || !strings.Contains(line, "ready") {
		t.Fatalf("expected ready line, got %q (%v)", line, err)
	}
	start := time.Now()
	if err := pool.Stop(context.Background(), key); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if elapsed := time.Since(start); elapsed < 100*time.Millisecond {
		t.Fatalf("Stop returned before SIGTERM grace elapsed (%v)", elapsed)
	}
	if proc.IsSameProcessAlive(ident.PID, ident.OSStartTime) {
		t.Fatalf("pid %d still alive after Stop", ident.PID)
	}
}

func TestPoolStopKillsSIGTERMResistantGrandchildTree(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX process-group test requires unix")
	}
	cases := []struct {
		name           string
		parentTrapTerm bool
	}{
		{name: "both_parent_and_grandchild_ignore_sigterm", parentTrapTerm: true},
		{name: "parent_exits_on_sigterm_grandchild_ignores_sigterm", parentTrapTerm: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := testutil.HermeticEnv(t)
			pidFile := filepath.Join(env.TmpDir, "grandchild.pid")

			parentTrap := ""
			if tc.parentTrapTerm {
				parentTrap = "trap '' TERM\n"
			}
			script := parentTrap + `
/bin/sh -c 'trap "" TERM; echo $$ > "$1"; while :; do sleep 0.2; done' sh "$1" &
echo ready
while :; do sleep 0.2; done
`
			pool := proc.NewPool(proc.PoolConfig{KillGrace: 150 * time.Millisecond})
			t.Cleanup(func() { _ = pool.StopAll(context.Background()) })

			key := testKey("isolated:" + tc.name)
			srv, _, err := pool.Acquire(context.Background(), key, proc.LaunchSpec{
				Binary: "/bin/sh",
				Args:   []string{"-c", script, "sh", pidFile},
				Env:    env.ChildEnv(),
			})
			if err != nil {
				t.Fatalf("Acquire: %v", err)
			}
			ident := srv.Identity()
			line, err := bufio.NewReader(srv.Stdout()).ReadString('\n')
			if err != nil || !strings.Contains(line, "ready") {
				t.Fatalf("expected ready, got %q (%v)", line, err)
			}

			gcPID := waitForPIDFile(t, pidFile)
			gcStart, err := proc.ProcessStartTime(gcPID)
			if err != nil || gcStart == 0 {
				t.Fatalf("expected live grandchild pid %d: start=%d err=%v", gcPID, gcStart, err)
			}

			if err := pool.Stop(context.Background(), key); err != nil {
				t.Fatalf("Stop: %v", err)
			}
			if proc.IsSameProcessAlive(ident.PID, ident.OSStartTime) {
				t.Fatalf("parent pid %d still alive after Stop", ident.PID)
			}
			waitForDead(t, gcPID, gcStart)
		})
	}
}

func waitForPIDFile(t *testing.T, path string) int {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		// #nosec G304 -- test reads its own t.TempDir() pid file.
		data, err := os.ReadFile(path)
		if err == nil {
			s := strings.TrimSpace(string(data))
			if s != "" {
				pid, perr := strconv.Atoi(s)
				if perr == nil && pid > 0 {
					return pid
				}
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for pid file %s", path)
	return 0
}

func waitForDead(t *testing.T, pid int, start uint64) {
	t.Helper()
	deadline := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if !proc.IsSameProcessAlive(pid, start) && errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	_ = syscall.Kill(pid, syscall.SIGKILL)
	t.Fatalf("orphan grandchild pid %d still alive after Stop", pid)
}
