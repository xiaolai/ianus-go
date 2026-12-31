package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/ipc"
	"github.com/xiaolai/ianus-go/pkg/quota"
	"github.com/xiaolai/ianus-go/pkg/runtime"
	"github.com/xiaolai/ianus-go/pkg/state"
)

type runtimeIPCHandler struct {
	rt          *runtime.Runtime
	defaultMode state.IsolationMode
	acctMu      sync.Mutex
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

func (h *runtimeIPCHandler) RunTurn(ctx context.Context, req ipc.RunTurnRequest) (ipc.RunTurnResult, error) {
	prompt := strings.TrimSpace(req.Prompt)
	if prompt == "" {
		return ipc.RunTurnResult{}, fmt.Errorf("%w: prompt is required", ipc.ErrInvalidParams)
	}
	sessionID := strings.TrimSpace(req.SessionID)
	if sessionID == "" {
		provStr := strings.TrimSpace(req.Provider)
		if provStr == "" {
			provStr = string(account.ProviderCodex)
		}
		p := account.Provider(provStr)
		if !p.Valid() {
			return ipc.RunTurnResult{}, fmt.Errorf("%w: unsupported provider %q", ipc.ErrInvalidParams, provStr)
		}
		isoMode := h.defaultMode
		if strings.TrimSpace(req.Mode) != "" {
			m, err := parseIsolationMode(req.Mode)
			if err != nil {
				return ipc.RunTurnResult{}, fmt.Errorf("%w: %w", ipc.ErrInvalidParams, err)
			}
			isoMode = m
		}
		acctID := strings.TrimSpace(req.AccountID)
		if acctID == "" {
			acctID = "default-" + string(p)
		}
		workDir := strings.TrimSpace(req.CWD)
		if workDir == "" {
			wd, err := os.Getwd()
			if err != nil {
				return ipc.RunTurnResult{}, err
			}
			workDir = wd
		}
		if !filepath.IsAbs(workDir) {
			return ipc.RunTurnResult{}, fmt.Errorf("%w: cwd must be absolute: %q", ipc.ErrInvalidParams, workDir)
		}
		if err := h.ensureAccount(ctx, acctID, p, isoMode); err != nil {
			return ipc.RunTurnResult{}, err
		}
		sess, err := h.rt.OpenSession(ctx, runtime.OpenSessionRequest{
			AccountID: acctID,
			CWD:       workDir,
			Model:     req.Model,
			ServerOpts: runtime.ServerOptions{
				CWD:        workDir,
				Model:      req.Model,
				BinaryPath: req.BinaryPath,
			},
		})
		if err != nil {
			return ipc.RunTurnResult{}, err
		}
		sessionID = sess.SessionID
	}

	res, err := h.rt.RunTurn(ctx, runtime.RunTurnRequest{
		TurnID:    req.TurnID,
		SessionID: sessionID,
		Principal: req.Principal,
		RequestID: req.RequestID,
		Prompt:    prompt,
		Model:     req.Model,
	})
	if err != nil {
		return ipc.RunTurnResult{}, err
	}
	outcomeSummary := res.Result.Summary
	summaryTrunc := res.Result.SummaryTruncated
	if len(outcomeSummary) > dialect.MaxSummaryBytes {
		b := dialect.NewBoundedUTF8(dialect.MaxSummaryBytes)
		b.WriteString(outcomeSummary)
		outcomeSummary = b.String()
		summaryTrunc = true
	}
	summary := outcomeSummary
	if res.State != state.TurnCompleted || res.Result.OutputSource == dialect.OutputConflict {
		summary = ""
		outcomeSummary = ""
		summaryTrunc = false
	} else if summary == "" && !res.Deduplicated && res.Result.OutputSource == "" {
		summary = collectTurnDeltas(ctx, h.rt, res.SessionID, res.TurnID)
		if len(summary) > dialect.MaxSummaryBytes {
			b := dialect.NewBoundedUTF8(dialect.MaxSummaryBytes)
			b.WriteString(summary)
			summary = b.String()
			summaryTrunc = true
		}
	}
	return ipc.RunTurnResult{
		TurnID:          res.TurnID,
		SessionID:       res.SessionID,
		State:           res.State.String(),
		CommittedOutput: res.CommittedOutput,
		Deduplicated:    res.Deduplicated,
		Summary:         summary,
		OutputSource:    string(res.Result.OutputSource),
		StopReason:      res.Result.StopReason,
		Error:           res.Result.Error,
		ErrorCode:       res.Result.ErrorCode,
		Result: ipc.RunTurnOutcome{
			Status:            res.Result.Status,
			Summary:           outcomeSummary,
			SummaryTruncated:  summaryTrunc,
			Output:            res.Result.Output,
			OutputSource:      string(res.Result.OutputSource),
			OutputItemID:      res.Result.OutputItemID,
			OutputBytes:       res.Result.OutputBytes,
			OutputTruncated:   res.Result.OutputTruncated,
			Error:             res.Result.Error,
			ErrorCode:         res.Result.ErrorCode,
			StopReason:        res.Result.StopReason,
			Conflict:          mapIPCConflict(res.Result.Conflict),
			Usage:             res.Result.Usage,
			PermissionDenials: res.Result.PermissionDenials,
		},
	}, nil
}

func (h *runtimeIPCHandler) ensureAccount(ctx context.Context, acctID string, p account.Provider, isoMode state.IsolationMode) error {
	h.acctMu.Lock()
	defer h.acctMu.Unlock()

	accts, err := h.rt.ListAccounts(ctx, p)
	if err != nil {
		return err
	}
	for _, a := range accts {
		if a.AccountID == acctID {
			if a.Mode != isoMode {
				return fmt.Errorf("account %q already registered with mode %s, requested %s", acctID, a.Mode.String(), isoMode.String())
			}
			return nil
		}
	}
	_, err = h.rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: acctID,
			Provider:  p,
			Mode:      isoMode,
			AuthState: state.AuthLoggedIn,
		},
	})
	return err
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
