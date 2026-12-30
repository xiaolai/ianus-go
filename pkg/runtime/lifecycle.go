package runtime

import (
	"context"
	"crypto/sha256"
	"errors"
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
	rt.leases.bindServerID(serverID, key)
	if dec.NextState == state.ServerStopped || dec.NextState == state.ServerRestarting {
		rt.approvals.FailServer(serverID, cause)
		rt.failServerTurns(serverID, cause)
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
	rt.mu.Lock()
	at := rt.turns[req.TurnID]
	var owner approval.CallerOwner
	if at != nil {
		owner = at.owner
	}
	rt.mu.Unlock()

	if at == nil {
		return dialect.ApprovalDecision{Kind: dialect.ApprovalDeny, Reason: "no active turn owner"}, approval.ErrApprovalOwnerMismatch
	}

	approvalID := fmt.Sprintf("apr-%d", rt.nextAprID.Add(1))
	opts := make([]approval.ApprovalOption, len(req.Options))
	for i, o := range req.Options {
		opts[i] = approval.ApprovalOption{OptionID: o.OptionID, Label: o.Label, Kind: o.Kind}
	}
	pending := approval.PendingRequest{
		ApprovalID:      approvalID,
		ServerID:        serverID,
		SessionID:       owner.SessionID,
		TurnID:          owner.TurnID,
		AccountID:       owner.AccountID,
		Generation:      owner.Generation,
		NativeRequestID: req.NativeRequestID,
		Kind:            req.Kind,
		Summary:         req.Summary,
		Options:         opts,
		RawPayload:      req.Raw,
		CreatedAt:       rt.now(),
	}
	ch, err := rt.approvals.Register(pending, owner)
	if err != nil {
		return dialect.ApprovalDecision{Kind: dialect.ApprovalCancel, Reason: err.Error()}, err
	}

	bgCtx := context.WithoutCancel(ctx)
	_, _ = rt.transitionTurn(bgCtx, owner.TurnID, state.EvTurnApprovalRequested, "", "")
	rt.publishEnvelope(bgCtx, activity.Envelope{
		TS:        rt.now(),
		ServerID:  serverID,
		SessionID: owner.SessionID,
		TurnID:    owner.TurnID,
		AccountID: owner.AccountID,
		Provider:  string(at.provider),
		Dialect:   at.dialectID,
		Level:     activity.LevelL0,
		Kind:      activity.KindApprovalReq,
		Payload: mustJSON(map[string]any{
			"approval_id":       approvalID,
			"native_request_id": req.NativeRequestID,
			"kind":              req.Kind,
			"summary":           req.Summary,
			"generation":        owner.Generation,
			"options":           opts,
		}),
	})

	var res approval.Result
	select {
	case res = <-ch:
	case <-ctx.Done():
		_ = rt.approvals.Resolve(approvalID, owner, approval.Decision{
			Kind:   approval.DecisionCancel,
			Reason: ctx.Err().Error(),
		})
		res = <-ch
	}

	if rt.approvals.PendingCount(owner.TurnID) == 0 {
		_, _ = rt.transitionTurn(bgCtx, owner.TurnID, state.EvTurnApprovalResolved, "", "")
	}
	return approvalToDialectDecision(res.Decision), res.Err
}

func (rt *Runtime) failServerTurns(serverID string, cause error) {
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
		_, _ = rt.transitionTurn(context.Background(), tid, state.EvTurnServerLost, "server_lost", msg)
	}
}

func (rt *Runtime) transitionTurn(ctx context.Context, turnID string, ev state.TurnEvent, errCode, errMsg string) (state.TurnState, error) {
	rt.mu.Lock()
	at := rt.turns[turnID]
	if at == nil {
		rt.mu.Unlock()
		return state.TurnLost, ErrTurnNotFound
	}
	prev := at.st
	pending := rt.approvals.PendingCount(turnID) > 0
	dec := state.StepTurn(state.TurnInput{
		Current:          prev,
		Event:            ev,
		Committed:        at.committed,
		PendingApprovals: pending,
	})
	if !dec.Valid {
		rt.mu.Unlock()
		return prev, nil
	}
	at.st = dec.NextState
	at.committed = dec.NextCommitted
	owner, serverID, provider, dialectID := at.owner, at.serverID, at.provider, at.dialectID
	if dec.NextState.IsTerminal() {
		delete(rt.turns, turnID)
	}
	rt.mu.Unlock()

	if dec.FailApprovals {
		failErr := approval.ErrTurnCancelled
		if dec.NextState == state.TurnLost {
			failErr = approval.ErrServerLost
		}
		rt.approvals.FailTurn(turnID, failErr)
	}

	var acts []journal.ActivityRecord
	if prev != dec.NextState && dec.NextState.IsTerminal() {
		acts = append(acts, turnTerminalActivity(serverID, owner, provider, dialectID, dec.NextState, errCode, errMsg))
	}
	expected := uint8(prev)
	rt.publishMu.Lock()
	_, _, err := rt.store.CommitTurnTransition(ctx, journal.TurnTransition{
		TurnID:        turnID,
		ExpectedGen:   owner.Generation,
		ExpectedState: &expected,
		NextState:     uint8(dec.NextState),
		Committed:     dec.NextCommitted,
		ErrorCode:     errCode,
		ErrorMessage:  errMsg,
		Activities:    acts,
	}, func(_ journal.TurnRecord, committed []journal.ActivityRecord) {
		rt.publishCommitted(committed)
	})
	rt.publishMu.Unlock()
	if err != nil {
		return dec.NextState, err
	}
	return dec.NextState, nil
}

func turnTerminalActivity(serverID string, owner approval.CallerOwner, provider account.Provider, dialectID string, st state.TurnState, errCode, errMsg string) journal.ActivityRecord {
	kind := activity.KindTurnCompleted
	switch st {
	case state.TurnFailed:
		kind = activity.KindTurnFailed
	case state.TurnCancelled:
		kind = activity.KindTurnCancelled
	case state.TurnLost:
		kind = activity.KindTurnLost
	case state.TurnRunning, state.TurnAwaitingApproval, state.TurnInterrupting, state.TurnCompleted:
	}
	payload := map[string]any{"state": st, "replay_allowed": false}
	if errCode != "" {
		payload["error_code"] = errCode
	}
	if errMsg != "" {
		payload["error"] = errMsg
	}
	return journal.ActivityRecord{
		ServerID:  serverID,
		SessionID: owner.SessionID,
		TurnID:    owner.TurnID,
		AccountID: owner.AccountID,
		Provider:  string(provider),
		Dialect:   dialectID,
		Level:     uint8(activity.LevelL0),
		Kind:      string(kind),
		Payload:   mustJSON(payload),
	}
}

func (rt *Runtime) executeTurn(ctx context.Context, at *activeTurn, prompt, model string) TurnResult {
	res, err := at.client.StartTurn(ctx, dialect.StartTurnRequest{
		SessionID: at.sessionID,
		NativeID:  at.nativeID,
		TurnID:    at.turnID,
		Prompt:    prompt,
		Model:     model,
	})
	ev, code, msg := classifyTurnOutcome(res, err)
	bgCtx := context.WithoutCancel(ctx)
	finalState, transErr := rt.transitionTurn(bgCtx, at.turnID, ev, code, msg)
	if errors.Is(transErr, ErrTurnNotFound) {
		// Another goroutine (e.g. crash handler) already sealed the turn terminally.
		if rec, gErr := rt.store.GetTurn(bgCtx, at.turnID); gErr == nil {
			return TurnResult{
				TurnID:          rec.TurnID,
				SessionID:       rec.SessionID,
				State:           state.TurnState(rec.State),
				CommittedOutput: rec.CommittedOutput,
				Result:          res,
				Err:             err,
			}
		}
	}
	committed := false
	if rec, gErr := rt.store.GetTurn(bgCtx, at.turnID); gErr == nil {
		finalState = state.TurnState(rec.State)
		committed = rec.CommittedOutput
	} else {
		rt.mu.Lock()
		committed = at.committed
		rt.mu.Unlock()
	}
	return TurnResult{
		TurnID:          at.turnID,
		SessionID:       at.sessionID,
		State:           finalState,
		CommittedOutput: committed,
		Result:          res,
		Err:             err,
	}
}

func classifyTurnOutcome(res dialect.TurnResult, err error) (state.TurnEvent, string, string) {
	if err != nil {
		if errors.Is(err, dialect.ErrClientClosed) {
			return state.EvTurnServerLost, "server_lost", err.Error()
		}
		if errors.Is(err, context.Canceled) {
			return state.EvTurnInterruptDone, "cancelled", err.Error()
		}
		return state.EvTurnFail, "turn_failed", err.Error()
	}
	switch res.Status {
	case "cancelled":
		return state.EvTurnInterruptDone, "cancelled", res.Error
	case "failed":
		return state.EvTurnFail, "turn_failed", res.Error
	case "lost":
		return state.EvTurnServerLost, "server_lost", res.Error
	default:
		return state.EvTurnComplete, "", ""
	}
}

func turnRequestDigest(prompt, model string) [32]byte {
	return sha256.Sum256([]byte(prompt + "\x00" + model))
}

func (rt *Runtime) now() time.Time {
	if rt.cfg.Clock != nil {
		return rt.cfg.Clock.Now().UTC()
	}
	return time.Now().UTC()
}
