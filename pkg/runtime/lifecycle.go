package runtime

import (
	"context"
	"fmt"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/approval"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/journal"
	"github.com/xiaolai/ianus-go/pkg/proc"
	"github.com/xiaolai/ianus-go/pkg/state"
)

type attachedServer struct {
	key     proc.ServerKey
	srv     *proc.Server
	client  dialect.SessionClient
	dialect dialect.Dialect
	profile account.ResolvedProfile
	info    dialect.ServerInfo
}

type activeTurn struct {
	turnID    string
	sessionID string
	serverID  string
	nativeID  string
	owner     approval.CallerOwner
	st        state.TurnState
	committed bool
	client    dialect.SessionClient
	provider  account.Provider
	dialectID string
}

func (rt *Runtime) publishEnvelope(ctx context.Context, env activity.Envelope) {
	red := rt.redactor.RedactEnvelope(env)
	rt.publishMu.Lock()
	defer rt.publishMu.Unlock()
	_, _ = rt.store.CommitActivity(ctx, envToJournal(red), func(saved journal.ActivityRecord) {
		rt.bus.Publish(envFromJournal(saved))
	})
}

func (rt *Runtime) publishCommitted(recs []journal.ActivityRecord) {
	for _, rec := range recs {
		rt.bus.Publish(envFromJournal(rec))
	}
}

func (rt *Runtime) handleServerState(serverID string, key proc.ServerKey, dec state.ServerDecision, cause error) {
	var detached *attachedServer
	stopping := dec.NextState == state.ServerStopped || dec.NextState == state.ServerRestarting
	if stopping {
		rt.mu.Lock()
		if att := rt.servers[serverID]; att != nil {
			detached = att
			delete(rt.servers, serverID)
			if rt.serversByKey[key] == att {
				delete(rt.serversByKey, key)
			}
		}
		rt.mu.Unlock()
		rt.failServerTurns(context.Background(), serverID, cause)
		rt.approvals.FailServer(serverID, cause)
		if detached != nil {
			_ = ignoreClosed(detached.client.Close())
			_ = detached.profile.CleanupGrokSock()
		}
	} else {
		rt.leases.bindServerID(serverID, key)
	}
	payload := map[string]any{
		"state":           dec.NextState,
		"detach_sessions": dec.DetachSessions,
		"replay_turns":    dec.ReplayTurns,
	}
	if cause != nil {
		payload["error"] = cause.Error()
	}
	rt.publishEnvelope(context.Background(), activity.Envelope{
		TS:        rt.now(),
		ServerID:  serverID,
		AccountID: key.AccountID,
		Provider:  key.Provider,
		Dialect:   key.Dialect,
		Level:     activity.LevelL0,
		Kind:      activity.KindServerState,
		Payload:   mustJSON(payload),
	})
	if stopping {
		rt.leases.evictServerID(serverID)
	}
}

func (rt *Runtime) handleServerStderr(serverID, redactedLine string) {
	key, _ := rt.leases.lookupKey(serverID)
	rt.publishEnvelope(context.Background(), activity.Envelope{
		TS:        rt.now(),
		ServerID:  serverID,
		AccountID: key.AccountID,
		Provider:  key.Provider,
		Dialect:   key.Dialect,
		Level:     activity.LevelL0,
		Kind:      activity.KindDiagnosticStderr,
		Payload:   mustJSON(map[string]string{"stderr": redactedLine}),
	})
}

func (rt *Runtime) handleFirstOutput(turnID string) {
	_, _ = rt.transitionTurn(context.Background(), turnID, state.EvTurnFirstOutput, "", "")
}

func (rt *Runtime) handleApprovalRequest(ctx context.Context, serverID string, req dialect.ApprovalRequest) (dialect.ApprovalDecision, error) {
	approvalID := fmt.Sprintf("apr-%d", rt.nextAprID.Add(1))
	opts := make([]approval.ApprovalOption, len(req.Options))
	for i, o := range req.Options {
		opts[i] = approval.ApprovalOption{OptionID: o.OptionID, Label: o.Label, Kind: o.Kind}
	}
	bgCtx := context.WithoutCancel(ctx)

	// Hold publishMu across turn eligibility check, ticket registration, and the
	// durable EvTurnApprovalRequested commit so cancel/close cannot race ahead
	// and strand an actionable ticket on an interrupting or terminal turn.
	rt.publishMu.Lock()
	rt.mu.Lock()
	closed := rt.closed
	at := rt.turns[req.TurnID]
	var (
		owner     approval.CallerOwner
		prev      state.TurnState
		committed bool
		provider  account.Provider
		dialectID string
	)
	if at != nil {
		owner, prev, committed = at.owner, at.st, at.committed
		provider, dialectID = at.provider, at.dialectID
	}
	rt.mu.Unlock()

	if closed {
		rt.publishMu.Unlock()
		return dialect.ApprovalDecision{Kind: dialect.ApprovalCancel, Reason: ErrRuntimeClosed.Error()}, ErrRuntimeClosed
	}
	if at == nil {
		rt.publishMu.Unlock()
		return dialect.ApprovalDecision{Kind: dialect.ApprovalDeny, Reason: "no active turn owner"}, approval.ErrApprovalOwnerMismatch
	}
	if prev.IsTerminal() || prev == state.TurnInterrupting {
		rt.publishMu.Unlock()
		return dialect.ApprovalDecision{Kind: dialect.ApprovalCancel, Reason: approval.ErrTurnCancelled.Error()}, approval.ErrTurnCancelled
	}
	probe := state.StepTurn(state.TurnInput{Current: prev, Event: state.EvTurnApprovalRequested, Committed: committed, PendingApprovals: true})
	if !probe.Valid {
		rt.publishMu.Unlock()
		return dialect.ApprovalDecision{Kind: dialect.ApprovalCancel, Reason: approval.ErrTurnCancelled.Error()}, approval.ErrTurnCancelled
	}

	pending := approval.PendingRequest{
		ApprovalID: approvalID, ServerID: serverID, SessionID: owner.SessionID,
		TurnID: owner.TurnID, AccountID: owner.AccountID, Generation: owner.Generation,
		NativeRequestID: req.NativeRequestID, Kind: req.Kind, Summary: req.Summary,
		Options: opts, RawPayload: req.Raw, CreatedAt: rt.now(),
	}
	ch, err := rt.approvals.Register(pending, owner)
	if err != nil {
		rt.publishMu.Unlock()
		return dialect.ApprovalDecision{Kind: dialect.ApprovalCancel, Reason: err.Error()}, err
	}

	reqAct := journal.ActivityRecord{
		ServerID: serverID, SessionID: owner.SessionID, TurnID: owner.TurnID,
		AccountID: owner.AccountID, Provider: string(provider), Dialect: dialectID,
		Level: uint8(activity.LevelL0), Kind: string(activity.KindApprovalReq),
		Payload: mustJSON(map[string]any{
			"approval_id": approvalID, "native_request_id": req.NativeRequestID,
			"kind": req.Kind, "summary": req.Summary, "generation": owner.Generation, "options": opts,
		}),
	}
	_, valid, transErr := rt.transitionTurnLocked(bgCtx, owner.TurnID, state.EvTurnApprovalRequested, "", "", []journal.ActivityRecord{reqAct})
	if transErr != nil || !valid {
		reason := "approval transition rejected"
		retErr := approval.ErrTurnCancelled
		if transErr != nil {
			reason = transErr.Error()
			retErr = transErr
		}
		_ = rt.approvals.Resolve(approvalID, owner, approval.Decision{Kind: approval.DecisionCancel, Reason: reason})
		rt.publishMu.Unlock()
		return dialect.ApprovalDecision{Kind: dialect.ApprovalCancel, Reason: reason}, retErr
	}
	rt.publishMu.Unlock()

	var res approval.Result
	select {
	case res = <-ch:
	case <-ctx.Done():
		_ = rt.approvals.Resolve(approvalID, owner, approval.Decision{Kind: approval.DecisionCancel, Reason: ctx.Err().Error()})
		res = <-ch
	}

	if rt.approvals.PendingCount(owner.TurnID) == 0 {
		_, _ = rt.transitionTurn(bgCtx, owner.TurnID, state.EvTurnApprovalResolved, "", "")
	}
	return approvalToDialectDecision(res.Decision), res.Err
}

func (rt *Runtime) failServerTurns(ctx context.Context, serverID string, cause error) {
	rt.mu.Lock()
	var turnIDs []string
	for tid, at := range rt.turns {
		if at.serverID == serverID && !at.st.IsTerminal() {
			turnIDs = append(turnIDs, tid)
		}
	}
	rt.mu.Unlock()

	msg := "server lost"
	if cause != nil {
		msg = cause.Error()
	}
	for _, tid := range turnIDs {
		_, _ = rt.transitionTurn(ctx, tid, state.EvTurnServerLost, "server_lost", msg)
	}
}

func (rt *Runtime) now() time.Time {
	if rt.cfg.Clock != nil {
		return rt.cfg.Clock.Now().UTC()
	}
	return time.Now().UTC()
}
