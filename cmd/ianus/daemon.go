package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/ipc"
	"github.com/xiaolai/ianus-go/pkg/quota"
	"github.com/xiaolai/ianus-go/pkg/runtime"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func defaultDaemonSocket(home string) string {
	return filepath.Join(home, "run", "ianus.sock")
}

func resolveDaemonSocket(socketFlag, home string) (string, error) {
	if s := strings.TrimSpace(socketFlag); s != "" {
		return filepath.Abs(filepath.Clean(s))
	}
	return filepath.Abs(filepath.Clean(defaultDaemonSocket(home)))
}

func cmdDaemon(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("daemon", flag.ContinueOnError)
	fs.Usage = func() {
		_, _ = fmt.Fprintln(fs.Output(), "usage: ianus daemon [--socket <path>] [--db <path>] [--home <dir>] [--mode isolated|native] [--json]")
		_, _ = fmt.Fprintln(fs.Output(), "serves owner-only local IPC (AF_UNIX on Unix; fail-closed elsewhere) until SIGINT/SIGTERM")
		fs.PrintDefaults()
	}
	socketFlag := fs.String("socket", "", "IPC socket path (default <home>/run/ianus.sock; max 103 bytes on Unix)")
	dbFlag := fs.String("db", "", "SQLite journal path override (default <home>/runtime.db)")
	home := fs.String("home", "", "runtime home directory (default $HOME/.codices)")
	mode := fs.String("mode", "isolated", "default isolation mode: isolated|native")
	asJSON := fs.Bool("json", false, "emit JSON readiness output")
	if helped, err := parseFlags(fs, args, stdout, stderr); err != nil || helped {
		return err
	}
	if fs.NArg() != 0 {
		return &exitCodeError{code: 2, err: fmt.Errorf("daemon accepts no positional arguments")}
	}
	isoMode, err := parseIsolationMode(*mode)
	if err != nil {
		return &exitCodeError{code: 2, err: err}
	}
	resolvedHome, err := resolveRuntimeHome(*home)
	if err != nil {
		return err
	}
	dbPath := strings.TrimSpace(*dbFlag)
	if dbPath == "" {
		dbPath = filepath.Join(resolvedHome, "runtime.db")
	} else {
		dbPath, err = filepath.Abs(filepath.Clean(dbPath))
		if err != nil {
			return err
		}
	}
	sockPath, err := resolveDaemonSocket(*socketFlag, resolvedHome)
	if err != nil {
		return err
	}
	if len(sockPath) > ipc.MaxSocketPathBytes {
		return fmt.Errorf("daemon socket path %q (%d bytes) exceeds %d-byte limit; pass --socket <short-path>", sockPath, len(sockPath), ipc.MaxSocketPathBytes)
	}

	cfg := runtime.DefaultConfig()
	cfg.HomeDir = resolvedHome
	cfg.DBPath = dbPath
	rt, err := runtime.Open(ctx, cfg)
	if err != nil {
		return err
	}
	defer closeRuntime(ctx, rt)

	return serveDaemon(ctx, rt, sockPath, dbPath, resolvedHome, isoMode, *asJSON, stdout)
}

func serveDaemon(ctx context.Context, rt *runtime.Runtime, sockPath, dbPath, home string, mode state.IsolationMode, asJSON bool, stdout io.Writer) error {
	handler := &runtimeIPCHandler{rt: rt, defaultMode: mode}
	srv, err := ipc.NewServer(ipc.ServerConfig{
		SocketPath: sockPath,
		Handler:    handler,
	})
	if err != nil {
		return err
	}
	if err := srv.Listen(ctx); err != nil {
		return err
	}
	defer func() { _ = srv.Close() }()

	if asJSON {
		ready := struct {
			OK      bool   `json:"ok"`
			Socket  string `json:"socket"`
			DB      string `json:"db"`
			Home    string `json:"home"`
			Mode    string `json:"mode"`
			PID     int    `json:"pid"`
			Version string `json:"version"`
		}{
			OK:      true,
			Socket:  srv.Addr(),
			DB:      dbPath,
			Home:    home,
			Mode:    mode.String(),
			PID:     os.Getpid(),
			Version: runtime.Version,
		}
		if err := writeJSON(stdout, ready); err != nil {
			return err
		}
	} else {
		_, _ = fmt.Fprintf(stdout, "ianus daemon listening socket=%s db=%s mode=%s pid=%d version=%s\n",
			srv.Addr(), dbPath, mode.String(), os.Getpid(), runtime.Version)
	}
	return srv.Serve(ctx)
}

func parseIsolationMode(raw string) (state.IsolationMode, error) {
	switch strings.TrimSpace(raw) {
	case "isolated":
		return state.IsolationIsolated, nil
	case "native":
		return state.IsolationNative, nil
	default:
		return 0, fmt.Errorf("invalid mode %q (expected isolated|native)", raw)
	}
}

type runtimeIPCHandler struct {
	rt          *runtime.Runtime
	defaultMode state.IsolationMode
}

func (h *runtimeIPCHandler) Ping(_ context.Context) (ipc.PingResult, error) {
	return ipc.PingResult{
		OK:        true,
		Version:   runtime.Version,
		PID:       os.Getpid(),
		Timestamp: time.Now().UTC().UnixNano(),
	}, nil
}

func (h *runtimeIPCHandler) ListServers(ctx context.Context) (ipc.PSResult, error) {
	doc, err := h.rt.Doctor(ctx)
	if err != nil {
		return ipc.PSResult{}, err
	}
	accts := make([]ipc.AccountSummary, 0, len(doc.Accounts))
	for _, a := range doc.Accounts {
		accts = append(accts, ipc.AccountSummary{
			AccountID:  a.AccountID,
			Provider:   string(a.Provider),
			Generation: a.Generation,
			AuthState:  a.AuthState.String(),
			Mode:       a.Mode.String(),
		})
	}
	srvs := make([]ipc.ServerSummary, 0, len(doc.ActiveServers))
	for _, s := range doc.ActiveServers {
		srvs = append(srvs, ipc.ServerSummary{
			ServerID:        s.ServerID,
			Dialect:         s.Dialect,
			Provider:        string(s.Provider),
			AccountID:       s.AccountID,
			IsolationScope:  s.IsolationScope,
			State:           s.State.String(),
			PID:             s.PID,
			PGID:            s.PGID,
			RestartAttempts: s.RestartAttempts,
			LastError:       s.LastError,
		})
	}
	return ipc.PSResult{
		Accounts:         accts,
		Servers:          srvs,
		ActiveLeases:     len(doc.ActiveLeases),
		PendingApprovals: doc.PendingApprovals,
	}, nil
}

func (h *runtimeIPCHandler) ProbeAccount(ctx context.Context, req ipc.ProbeRequest) (ipc.ProbeResult, error) {
	var filterMode *state.IsolationMode
	if strings.TrimSpace(req.Mode) != "" {
		m, err := parseIsolationMode(req.Mode)
		if err != nil {
			return ipc.ProbeResult{}, fmt.Errorf("%w: %w", ipc.ErrInvalidParams, err)
		}
		filterMode = &m
	}
	var filterProvider account.Provider
	if strings.TrimSpace(req.Provider) != "" {
		p := account.Provider(strings.TrimSpace(req.Provider))
		if !p.Valid() {
			return ipc.ProbeResult{}, fmt.Errorf("%w: unsupported provider %q", ipc.ErrInvalidParams, req.Provider)
		}
		filterProvider = p
	}

	var accountIDs []string
	if strings.TrimSpace(req.AccountID) != "" {
		accountIDs = []string{strings.TrimSpace(req.AccountID)}
	} else {
		accts, err := h.rt.ListAccounts(ctx, filterProvider)
		if err != nil {
			return ipc.ProbeResult{}, err
		}
		for _, a := range accts {
			if filterMode != nil && a.Mode != *filterMode {
				continue
			}
			accountIDs = append(accountIDs, a.AccountID)
		}
	}

	obsOut := make([]ipc.ProbeObservation, 0, len(accountIDs))
	opts := runtime.ProbeOptions{
		IncludeModels: req.IncludeModels,
		NoPersist:     req.NoPersist,
	}
	for _, id := range accountIDs {
		if req.Cached {
			snaps, err := h.rt.GetQuotaSnapshot(ctx, id)
			if err != nil {
				return ipc.ProbeResult{}, err
			}
			for _, obs := range snaps {
				obsOut = append(obsOut, mapProbeObservation(obs))
			}
			continue
		}
		obs, err := h.rt.ProbeAccount(ctx, id, opts)
		if err != nil {
			return ipc.ProbeResult{}, err
		}
		obsOut = append(obsOut, mapProbeObservation(obs))
	}
	return ipc.ProbeResult{Observations: obsOut}, nil
}

func mapProbeObservation(obs quota.Observation) ipc.ProbeObservation {
	out := ipc.ProbeObservation{
		AccountID:    obs.AccountID,
		Provider:     string(obs.Provider),
		Scope:        string(obs.Scope),
		ScopeKey:     obs.ScopeKey,
		Source:       string(obs.Source),
		Availability: string(obs.Availability),
		Stale:        obs.Stale,
		LastError:    obs.Error,
	}
	if len(obs.Windows) == 1 {
		out.WindowStatus = string(obs.Windows[0].Status)
		if obs.Windows[0].RemainingPct != nil {
			bp := int64(math.Round(*obs.Windows[0].RemainingPct * 100))
			out.RemainingBP = &bp
		}
	}
	if raw, err := json.Marshal(obs); err == nil {
		out.Details = raw
	}
	return out
}

func (h *runtimeIPCHandler) CancelTurn(ctx context.Context, req ipc.CancelTurnRequest) (ipc.CancelTurnResult, error) {
	err := h.rt.CancelTurn(ctx, req.TurnID)
	if errors.Is(err, runtime.ErrTurnNotFound) {
		return ipc.CancelTurnResult{TurnID: req.TurnID, Cancelled: false}, nil
	}
	if err != nil {
		return ipc.CancelTurnResult{TurnID: req.TurnID, Cancelled: false}, err
	}
	return ipc.CancelTurnResult{TurnID: req.TurnID, Cancelled: true}, nil
}

func (h *runtimeIPCHandler) Subscribe(ctx context.Context, req ipc.SubscribeRequest) (<-chan ipc.Event, error) {
	maxLevel := activity.LevelL2
	if req.MaxLevel != nil {
		if *req.MaxLevel > uint8(activity.LevelL2) {
			return nil, fmt.Errorf("%w: invalid max_level %d", ipc.ErrInvalidParams, *req.MaxLevel)
		}
		maxLevel = activity.Level(*req.MaxLevel)
	}
	var kinds []activity.Kind
	if len(req.Kinds) > 0 {
		kinds = make([]activity.Kind, len(req.Kinds))
		for i, k := range req.Kinds {
			kinds[i] = activity.Kind(k)
		}
	}
	filter := activity.Filter{
		ServerID:  req.ServerID,
		SessionID: req.SessionID,
		TurnID:    req.TurnID,
		AccountID: req.AccountID,
		MaxLevel:  maxLevel,
		Kinds:     kinds,
	}
	hist, sub, err := h.rt.SubscribeFrom(ctx, req.AfterSeq, filter)
	if err != nil {
		return nil, err
	}

	out := make(chan ipc.Event, ipc.DefaultSubscribeBuffer)
	go func() {
		defer close(out)
		defer sub.Close()
		for _, env := range hist {
			select {
			case <-ctx.Done():
				return
			case out <- mapActivityEvent(env):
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
				case <-ctx.Done():
					return
				case out <- mapActivityEvent(env):
				}
			}
		}
	}()
	return out, nil
}

func mapActivityEvent(env activity.Envelope) ipc.Event {
	var ts int64
	if !env.TS.IsZero() {
		ts = env.TS.UTC().UnixNano()
	}
	return ipc.Event{
		Seq:       env.Seq,
		TS:        ts,
		ServerID:  env.ServerID,
		SessionID: env.SessionID,
		TurnID:    env.TurnID,
		AccountID: env.AccountID,
		Provider:  env.Provider,
		Dialect:   env.Dialect,
		Level:     uint8(env.Level),
		Kind:      string(env.Kind),
		Payload:   env.Payload,
		Redacted:  env.Redacted,
	}
}
