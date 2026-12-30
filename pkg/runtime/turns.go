package runtime

import (
	"context"
	"crypto/sha256"
	"errors"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/approval"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/journal"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func (rt *Runtime) transitionTurn(ctx context.Context, turnID string, ev state.TurnEvent, errCode, errMsg string) (state.TurnState, error) {
	rt.publishMu.Lock()
	defer rt.publishMu.Unlock()
	next, _, err := rt.transitionTurnLocked(ctx, turnID, ev, errCode, errMsg, nil)
	return next, err
}

// transitionTurnLocked serializes turn state evaluation, durable SQLite commit,
// activity broadcast, in-memory state update, and approval teardown.
// Callers must hold rt.publishMu (and must not hold rt.mu).
func (rt *Runtime) transitionTurnLocked(
	ctx context.Context,
	turnID string,
	ev state.TurnEvent,
	errCode, errMsg string,
	extraActs []journal.ActivityRecord,
) (state.TurnState, bool, error) {
	rt.mu.Lock()
	at := rt.turns[turnID]
	if at == nil {
		rt.mu.Unlock()
		return state.TurnLost, false, ErrTurnNotFound
	}
	prev := at.st
	prevCommitted := at.committed
	owner, serverID, provider, dialectID := at.owner, at.serverID, at.provider, at.dialectID
	rt.mu.Unlock()

	pending := rt.approvals.PendingCount(turnID) > 0
	dec := state.StepTurn(state.TurnInput{
		Current:          prev,
		Event:            ev,
		Committed:        prevCommitted,
		PendingApprovals: pending,
	})
	if !dec.Valid {
		return prev, false, nil
	}
	if dec.NextState == prev && dec.NextCommitted == prevCommitted && errCode == "" && errMsg == "" && !dec.FailApprovals && len(extraActs) == 0 {
		return dec.NextState, true, nil
	}

	var acts []journal.ActivityRecord
	if prev != dec.NextState && dec.NextState.IsTerminal() {
		acts = append(acts, turnTerminalActivity(serverID, owner, provider, dialectID, dec.NextState, errCode, errMsg))
	}
	acts = append(acts, extraActs...)
	expected := uint8(prev)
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
	if err != nil {
		return prev, false, err
	}

	rt.mu.Lock()
	at.st = dec.NextState
	at.committed = dec.NextCommitted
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
	return dec.NextState, true, nil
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
	if hit429, reason := isQuota429TurnOutcome(res, err); hit429 {
		rt.recordTurnQuota429(bgCtx, at, reason)
	}
	var transErr error
	if ev == state.EvTurnInterruptDone {
		// StepTurn rejects EvTurnInterruptDone from Running/AwaitingApproval;
		// transition through EvTurnCancel first so TurnCancelled persists durably.
		_, transErr = rt.transitionTurn(bgCtx, at.turnID, state.EvTurnCancel, "", "")
		if transErr == nil {
			_, transErr = rt.transitionTurn(bgCtx, at.turnID, state.EvTurnInterruptDone, code, msg)
		}
	} else {
		_, transErr = rt.transitionTurn(bgCtx, at.turnID, ev, code, msg)
	}
	if transErr != nil && !errors.Is(transErr, ErrTurnNotFound) {
		if err == nil {
			err = transErr
		} else {
			err = errors.Join(err, transErr)
		}
	}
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
	var finalState state.TurnState
	committed := false
	if rec, gErr := rt.store.GetTurn(bgCtx, at.turnID); gErr == nil {
		finalState = state.TurnState(rec.State)
		committed = rec.CommittedOutput
	} else {
		rt.mu.Lock()
		finalState = at.st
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
