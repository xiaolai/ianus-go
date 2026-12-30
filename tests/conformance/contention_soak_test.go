package conformance_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/ipc"
	"github.com/xiaolai/ianus-go/pkg/journal"
	"github.com/xiaolai/ianus-go/pkg/quota"
	"github.com/xiaolai/ianus-go/pkg/runtime"
	"github.com/xiaolai/ianus-go/pkg/state"
	ianussync "github.com/xiaolai/ianus-go/pkg/sync"
)

type soakQuotaRunner struct{}

func (soakQuotaRunner) Run(_ context.Context, spec quota.RunSpec) (quota.RunResult, error) {
	if len(spec.Args) > 0 && spec.Args[0] == "usage" {
		out := `{"command":{"data":{"groups":[{"name":"Gemini","slug":"gemini","buckets":[{"id":"5h","name":"5h","remaining_pct":80}]}]}}}`
		return quota.RunResult{ExitCode: 0, Stdout: []byte(out)}, nil
	}
	return quota.RunResult{ExitCode: 0, Stdout: []byte(`{"loggedIn":true}`)}, nil
}

type soakIPCHandler struct {
	rt         *runtime.Runtime
	runSessID  string
	cancSessID string
	probeAcct  string
}

func (h *soakIPCHandler) Ping(_ context.Context) (ipc.PingResult, error) {
	return ipc.PingResult{OK: true, Version: runtime.Version, PID: os.Getpid(), Timestamp: time.Now().UTC().UnixNano()}, nil
}

func (h *soakIPCHandler) ListServers(ctx context.Context) (ipc.PSResult, error) {
	doc, err := h.rt.Doctor(ctx)
	if err != nil {
		return ipc.PSResult{}, err
	}
	accts := make([]ipc.AccountSummary, 0, len(doc.Accounts))
	for _, a := range doc.Accounts {
		accts = append(accts, ipc.AccountSummary{
			AccountID: a.AccountID, Provider: string(a.Provider), Generation: a.Generation,
			AuthState: a.AuthState.String(), Mode: a.Mode.String(),
		})
	}
	srvs := make([]ipc.ServerSummary, 0, len(doc.ActiveServers))
	for _, s := range doc.ActiveServers {
		srvs = append(srvs, ipc.ServerSummary{
			ServerID: s.ServerID, Dialect: s.Dialect, Provider: string(s.Provider),
			AccountID: s.AccountID, IsolationScope: s.IsolationScope, State: s.State.String(),
			PID: s.PID, PGID: s.PGID,
		})
	}
	return ipc.PSResult{Accounts: accts, Servers: srvs, ActiveLeases: len(doc.ActiveLeases), PendingApprovals: doc.PendingApprovals}, nil
}

func (h *soakIPCHandler) ProbeAccount(ctx context.Context, req ipc.ProbeRequest) (ipc.ProbeResult, error) {
	id := req.AccountID
	if id == "" {
		id = h.probeAcct
	}
	obs, err := h.rt.ProbeAccount(ctx, id, runtime.ProbeOptions{})
	if err != nil {
		return ipc.ProbeResult{}, err
	}
	return ipc.ProbeResult{Observations: []ipc.ProbeObservation{{
		AccountID: obs.AccountID, Provider: string(obs.Provider), Scope: string(obs.Scope),
		Source: string(obs.Source), Availability: string(obs.Availability),
	}}}, nil
}

func (h *soakIPCHandler) RunTurn(ctx context.Context, req ipc.RunTurnRequest) (ipc.RunTurnResult, error) {
	sid := req.SessionID
	if sid == "" {
		sid = h.runSessID
	}
	res, err := h.rt.RunTurn(ctx, runtime.RunTurnRequest{
		TurnID: req.TurnID, SessionID: sid, Prompt: req.Prompt,
	})
	if err != nil && res.TurnID == "" {
		return ipc.RunTurnResult{}, err
	}
	return ipc.RunTurnResult{TurnID: res.TurnID, SessionID: res.SessionID, State: res.State.String()}, nil
}

func (h *soakIPCHandler) CancelTurn(ctx context.Context, req ipc.CancelTurnRequest) (ipc.CancelTurnResult, error) {
	err := h.rt.CancelTurn(ctx, req.TurnID)
	if errors.Is(err, runtime.ErrTurnNotFound) {
		return ipc.CancelTurnResult{TurnID: req.TurnID, Cancelled: false}, nil
	}
	return ipc.CancelTurnResult{TurnID: req.TurnID, Cancelled: err == nil}, err
}

func (h *soakIPCHandler) Subscribe(ctx context.Context, req ipc.SubscribeRequest) (<-chan ipc.Event, error) {
	hist, sub, err := h.rt.SubscribeFrom(ctx, req.AfterSeq, activity.FilterAll())
	if err != nil {
		return nil, err
	}
	out := make(chan ipc.Event, 2048)
	go func() {
		defer close(out)
		defer sub.Close()
		for _, env := range hist {
			select {
			case out <- mapSoakEvent(env):
			case <-ctx.Done():
				return
			}
		}
		for {
			select {
			case <-ctx.Done():
				return
			case env, ok := <-sub.Events():
				if !ok {
					return
				}
				select {
				case out <- mapSoakEvent(env):
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return out, nil
}

func mapSoakEvent(env activity.Envelope) ipc.Event {
	var payload json.RawMessage
	if len(env.Payload) > 0 {
		payload = append(json.RawMessage(nil), env.Payload...)
	}
	return ipc.Event{
		Seq: env.Seq, TS: env.TS.UTC().UnixNano(), ServerID: env.ServerID, SessionID: env.SessionID,
		TurnID: env.TurnID, AccountID: env.AccountID, Provider: env.Provider, Dialect: env.Dialect,
		Level: uint8(env.Level), Kind: string(env.Kind), Payload: payload, Redacted: true,
	}
}

func soakSocketPath(t *testing.T) string {
	t.Helper()
	if goruntime.GOOS == "windows" {
		return fmt.Sprintf(`\\.\pipe\ianus-soak-%d-%d`, os.Getpid(), time.Now().UnixNano())
	}
	dir, err := os.MkdirTemp("", "isoak-")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return filepath.Join(dir, "d.sock")
}

func isBusyErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "sqlite_busy") || strings.Contains(msg, "database is locked")
}

func TestContentionSoak(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	home := t.TempDir()
	dbPath := filepath.Join(home, "runtime.db")
	nativeDir := filepath.Join(t.TempDir(), "native-agy")
	if err := os.MkdirAll(nativeDir, 0o700); err != nil {
		t.Fatalf("mkdir nativeDir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(nativeDir, "AGENTS.md"), []byte("# Soak\n"), 0o600); err != nil {
		t.Fatalf("write AGENTS.md: %v", err)
	}

	burstWrap := makeWrapper(t, "acp-burst")
	cancelWrap := makeWrapper(t, "approval-race")
	cfg := runtime.DefaultConfig()
	cfg.HomeDir = home
	cfg.DBPath = dbPath
	cfg.GOOS = goruntime.GOOS
	cfg.KillGrace = 250 * time.Millisecond
	cfg.BusBufferSize = 4096
	cfg.QuotaRunner = soakQuotaRunner{}
	cfg.BinaryOverrides = map[account.Provider]string{account.ProviderAgy: burstWrap}

	rt, err := runtime.Open(ctx, cfg)
	if err != nil {
		t.Fatalf("runtime.Open: %v", err)
	}
	defer func() { _ = rt.Close(context.Background()) }()

	for _, id := range []string{"soak-run", "soak-cancel", "soak-probe"} {
		if _, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{
			RegisterRequest: account.RegisterRequest{
				AccountID: id, Provider: account.ProviderAgy, Mode: state.IsolationIsolated, AuthState: state.AuthLoggedIn,
			},
		}); err != nil {
			t.Fatalf("RegisterAccount(%s): %v", id, err)
		}
	}
	runSess, err := rt.OpenSession(ctx, runtime.OpenSessionRequest{AccountID: "soak-run", CWD: home})
	if err != nil {
		t.Fatalf("OpenSession run: %v", err)
	}
	cancSess, err := rt.OpenSession(ctx, runtime.OpenSessionRequest{
		AccountID: "soak-cancel", CWD: home,
		ServerOpts: runtime.ServerOptions{CWD: home, BinaryPath: cancelWrap},
	})
	if err != nil {
		t.Fatalf("OpenSession cancel: %v", err)
	}

	// Open standalone journal handle on the same SQLite DB for concurrent prune/compact.
	// Use a 15s busy timeout because VACUUM needs an exclusive snapshot while -race
	// synchronous(FULL) acp-burst writes contend continuously (DefaultBusyTimeout=5s
	// can otherwise starve VACUUM into SQLITE_BUSY).
	jStore, err := journal.Open(dbPath, journal.Options{BusyTimeout: 15 * time.Second})
	if err != nil {
		t.Fatalf("journal.Open standalone: %v", err)
	}
	defer func() { _ = jStore.Close() }()

	sock := soakSocketPath(t)
	srv, err := ipc.NewServer(ipc.ServerConfig{
		SocketPath:      sock,
		SubscribeBuffer: 4096,
		Handler: &soakIPCHandler{
			rt: rt, runSessID: runSess.SessionID, cancSessID: cancSess.SessionID, probeAcct: "soak-probe",
		},
	})
	if err != nil {
		t.Fatalf("ipc.NewServer: %v", err)
	}
	srvCtx, srvCancel := context.WithCancel(ctx)
	if err := srv.Listen(srvCtx); err != nil {
		t.Fatalf("srv.Listen: %v", err)
	}
	srvDone := make(chan error, 1)
	go func() { srvDone <- srv.Serve(srvCtx) }()
	defer func() {
		srvCancel()
		_ = srv.Close()
		if sErr := <-srvDone; sErr != nil {
			t.Errorf("srv.Serve: %v", sErr)
		}
	}()

	cli, err := ipc.Dial(ctx, sock)
	if err != nil {
		t.Fatalf("ipc.Dial: %v", err)
	}
	defer func() { _ = cli.Close() }()

	// Record starting cursor so subscriber checks all newly emitted events have zero seq gaps.
	docStart, err := rt.Doctor(ctx)
	if err != nil {
		t.Fatalf("Doctor start: %v", err)
	}
	subCtx, subCancel := context.WithCancel(ctx)
	sub, err := cli.Subscribe(subCtx, ipc.SubscribeRequest{AfterSeq: docStart.LastSeq})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	var (
		subErrMu sync.Mutex
		subErr   error
		subCount atomic.Int64
		subWG    sync.WaitGroup
	)
	subWG.Add(1)
	go func() {
		defer subWG.Done()
		lastSeq := docStart.LastSeq
		for msg := range sub.Messages() {
			if msg.Lagged != nil {
				subErrMu.Lock()
				subErr = fmt.Errorf("subscriber lagged: %+v", msg.Lagged)
				subErrMu.Unlock()
				return
			}
			if msg.Event == nil {
				continue
			}
			if msg.Event.Seq != lastSeq+1 {
				subErrMu.Lock()
				subErr = fmt.Errorf("sequence gap/dup: got %d after %d", msg.Event.Seq, lastSeq)
				subErrMu.Unlock()
				return
			}
			lastSeq = msg.Event.Seq
			subCount.Add(1)
		}
	}()

	errCh := make(chan error, 64)
	reportErr := func(label string, e error) {
		if e == nil {
			return
		}
		if isBusyErr(e) {
			errCh <- fmt.Errorf("%s hit SQLITE_BUSY: %w", label, e)
			return
		}
		errCh <- fmt.Errorf("%s: %w", label, e)
	}

	var wg sync.WaitGroup
	// Worker 1: IPC Ping + PS + RunTurn.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range 6 {
			if _, e := cli.Ping(ctx); e != nil {
				reportErr("ping", e)
				return
			}
			if _, e := cli.PS(ctx); e != nil {
				reportErr("ps", e)
				return
			}
			res, e := cli.RunTurn(ctx, ipc.RunTurnRequest{
				TurnID: fmt.Sprintf("soak-rt-%d", i), SessionID: runSess.SessionID, Prompt: "go",
			})
			if e != nil || res.State != "completed" {
				reportErr("run_turn", fmt.Errorf("res=%+v err=%w", res, e))
				return
			}
		}
	}()

	// Worker 2: IPC CancelTurn against approval-race turn.
	wg.Add(1)
	go func() {
		defer wg.Done()
		cCli, dErr := ipc.Dial(ctx, sock)
		if dErr != nil {
			reportErr("cancel_dial", dErr)
			return
		}
		defer func() { _ = cCli.Close() }()
		for i := range 3 {
			tid := fmt.Sprintf("soak-canc-%d", i)
			tDone := make(chan error, 1)
			go func() {
				_, tErr := cCli.RunTurn(ctx, ipc.RunTurnRequest{
					TurnID: tid, SessionID: cancSess.SessionID, Prompt: "wait",
				})
				tDone <- tErr
			}()
			deadline := time.Now().Add(3 * time.Second)
			cancelled := false
			for time.Now().Before(deadline) {
				res, cErr := cliCancelSafe(ctx, sock, tid)
				if isBusyErr(cErr) {
					reportErr("cancel_turn", cErr)
					break
				}
				if cErr == nil && res.Cancelled {
					cancelled = true
					break
				}
				time.Sleep(15 * time.Millisecond)
			}
			if !cancelled {
				reportErr("cancel_turn", fmt.Errorf("failed to cancel %s", tid))
			}
			if e := <-tDone; e != nil && !isBusyErr(e) {
				// Non-busy terminal failure is unexpected for approval-race cancel.
				reportErr("cancel_run_wait", e)
			} else if isBusyErr(e) {
				reportErr("cancel_run_wait", e)
			}
		}
	}()

	// Worker 3: Standalone journal PruneActivities + Compact.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 8 {
			if _, e := jStore.PruneActivities(ctx, journal.PruneOptions{
				BeforeSeq: uint64(max(0, docStart.LastSeq)), KeepMinRows: 50,
			}); e != nil {
				reportErr("journal_prune", e)
				return
			}
			if e := jStore.Compact(ctx); e != nil {
				reportErr("journal_compact", e)
				return
			}
			time.Sleep(15 * time.Millisecond)
		}
	}()

	// Worker 4: Safe native Sync.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range 6 {
			content := fmt.Sprintf("# Soak %d\n", i)
			if e := os.WriteFile(filepath.Join(nativeDir, "AGENTS.md"), []byte(content), 0o600); e != nil {
				reportErr("sync_write", e)
				return
			}
			if _, e := rt.SyncFromNative(ctx, ianussync.Request{
				Provider: account.ProviderAgy, AccountID: "soak-probe",
				NativeDir: nativeDir, HomeRoot: home, Force: true,
			}); e != nil {
				reportErr("sync", e)
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()

	// Worker 5: Active quota Probe.
	wg.Add(1)
	go func() {
		defer wg.Done()
		pCli, dErr := ipc.Dial(ctx, sock)
		if dErr != nil {
			reportErr("probe_dial", dErr)
			return
		}
		defer func() { _ = pCli.Close() }()
		for range 8 {
			if _, e := pCli.Probe(ctx, ipc.ProbeRequest{AccountID: "soak-probe"}); e != nil {
				reportErr("probe", e)
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()

	wg.Wait()
	subCancel()
	_ = sub.Close()
	subWG.Wait()
	close(errCh)

	for e := range errCh {
		t.Errorf("soak worker error: %v", e)
	}
	subErrMu.Lock()
	sErr := subErr
	subErrMu.Unlock()
	if sErr != nil {
		t.Fatalf("subscriber invariant violated: %v", sErr)
	}
	if s := sub.Err(); s != nil && !errors.Is(s, context.Canceled) {
		t.Fatalf("unexpected subscriber error: %v", s)
	}
	if subCount.Load() == 0 {
		t.Fatal("expected subscriber to observe live activity events")
	}
}

func cliCancelSafe(ctx context.Context, sock, turnID string) (ipc.CancelTurnResult, error) {
	c, err := ipc.Dial(ctx, sock)
	if err != nil {
		return ipc.CancelTurnResult{}, err
	}
	defer func() { _ = c.Close() }()
	return c.CancelTurn(ctx, turnID)
}
