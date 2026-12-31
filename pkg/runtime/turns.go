package runtime

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"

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
	next, _, err := rt.transitionTurnOutcomeLocked(ctx, turnID, ev, errCode, errMsg, nil, nil)
	return next, err
}

func (rt *Runtime) transitionTurnOutcome(ctx context.Context, turnID string, ev state.TurnEvent, errCode, errMsg string, outcome *dialect.TurnResult) (state.TurnState, error) {
	rt.publishMu.Lock()
	defer rt.publishMu.Unlock()
	next, _, err := rt.transitionTurnOutcomeLocked(ctx, turnID, ev, errCode, errMsg, nil, outcome)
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
	return rt.transitionTurnOutcomeLocked(ctx, turnID, ev, errCode, errMsg, extraActs, nil)
}

func (rt *Runtime) transitionTurnOutcomeLocked(
	ctx context.Context,
	turnID string,
	ev state.TurnEvent,
	errCode, errMsg string,
	extraActs []journal.ActivityRecord,
	outcome *dialect.TurnResult,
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
		acts = append(acts, turnTerminalActivity(serverID, owner, provider, dialectID, dec.NextState, errCode, errMsg, outcome))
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

func turnTerminalActivity(
	serverID string,
	owner approval.CallerOwner,
	provider account.Provider,
	dialectID string,
	st state.TurnState,
	errCode, errMsg string,
	outcome *dialect.TurnResult,
) journal.ActivityRecord {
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
	payload := map[string]any{
		"state":          st,
		"replay_allowed": false,
		"outcome_v":      1,
	}
	if errCode != "" {
		payload["error_code"] = errCode
	}
	if errMsg != "" {
		payload["error"] = errMsg
	}
	if outcome == nil {
		payload["output_source"] = dialect.OutputNone
	} else {
		payload["status"] = outcome.Status
		if outcome.StopReason != "" {
			payload["stop_reason"] = outcome.StopReason
		}
		src := outcome.OutputSource
		if src == "" {
			src = dialect.OutputNone
		}
		payload["output_source"] = src
		if outcome.OutputItemID != "" {
			payload["output_item_id"] = outcome.OutputItemID
		}
		payload["output_bytes"] = outcome.OutputBytes
		payload["output_truncated"] = outcome.OutputTruncated
		payload["summary_truncated"] = outcome.SummaryTruncated
		if outcome.OutputSource == dialect.OutputConflict && outcome.Conflict != nil {
			payload["conflict"] = outcome.Conflict
		}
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
	ev, code, msg := classifyTurnOutcome(at.dialectID, res, err)
	res = normalizeTurnResult(ev, code, msg, res)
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
			_, transErr = rt.transitionTurnOutcome(bgCtx, at.turnID, state.EvTurnInterruptDone, code, msg, &res)
		}
	} else {
		_, transErr = rt.transitionTurnOutcome(bgCtx, at.turnID, ev, code, msg, &res)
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

func classifyTurnOutcome(dialectID string, res dialect.TurnResult, err error) (state.TurnEvent, string, string) {
	if err != nil {
		if errors.Is(err, dialect.ErrClientClosed) {
			return state.EvTurnServerLost, "server_lost", err.Error()
		}
		if errors.Is(err, context.Canceled) {
			return state.EvTurnInterruptDone, "cancelled", err.Error()
		}
		return state.EvTurnFail, "turn_failed", err.Error()
	}
	if res.OutputSource == dialect.OutputConflict {
		msg := res.Error
		if msg == "" {
			msg = "output conflict: streamed delta contradicted item/completed text"
		}
		return state.EvTurnFail, "output_conflict", msg
	}
	switch res.Status {
	case "completed":
		if dialectID == string(dialect.DialectCodexApp) && res.StopReason != "completed" {
			return state.EvTurnFail, "invalid_terminal_status", fmt.Sprintf("codexapp: invalid terminal status %q", res.StopReason)
		}
		return state.EvTurnComplete, "", ""
	case "cancelled":
		return state.EvTurnInterruptDone, pickNonEmpty(res.ErrorCode, "cancelled"), res.Error
	case "failed":
		return state.EvTurnFail, pickNonEmpty(res.ErrorCode, "turn_failed"), res.Error
	case "lost":
		return state.EvTurnServerLost, pickNonEmpty(res.ErrorCode, "server_lost"), res.Error
	case "max_tokens", "max_turn_requests", "refusal":
		if dialectID == string(dialect.DialectCodexApp) {
			return state.EvTurnFail, "invalid_terminal_status", fmt.Sprintf("codexapp: invalid terminal status %q", res.Status)
		}
		return state.EvTurnComplete, "", ""
	default:
		return state.EvTurnFail, "invalid_terminal_status", fmt.Sprintf("invalid terminal status %q", res.Status)
	}
}

func normalizeTurnResult(ev state.TurnEvent, code, msg string, res dialect.TurnResult) dialect.TurnResult {
	if ev == state.EvTurnFail && (res.Status == "completed" || res.OutputSource == dialect.OutputConflict || code == "invalid_terminal_status") {
		res.Status = "failed"
		res.ErrorCode = code
		if res.Error == "" && msg != "" {
			res.Error = msg
		}
		res.Output = ""
		res.OutputBytes = 0
		res.OutputTruncated = false
		if res.OutputSource == dialect.OutputConflict {
			res.Summary = ""
			res.SummaryTruncated = false
		} else {
			res.OutputSource = dialect.OutputNone
			res.OutputItemID = ""
		}
		return res
	}
	if ev != state.EvTurnComplete {
		res.Output = ""
		res.OutputBytes = 0
		res.OutputTruncated = false
		if res.OutputSource == dialect.OutputConflict {
			res.Summary = ""
			res.SummaryTruncated = false
		} else if res.OutputSource != "" {
			res.OutputSource = dialect.OutputNone
			res.OutputItemID = ""
		}
	}
	return res
}

func pickNonEmpty(v, fallback string) string {
	if v != "" {
		return v
	}
	return fallback
}

func turnRequestDigest(prompt, model string) [32]byte {
	return sha256.Sum256([]byte(prompt + "\x00" + model))
}
