package state

// StepServer evaluates one server lifecycle transition.
// It fails closed on out-of-range inputs, preserves ServerStopped, and never
// requests automatic turn replay.
func StepServer(in ServerInput) ServerDecision {
	if in.Current > ServerStopped || in.Event > EvServerReapComplete {
		return ServerDecision{NextState: ServerStopped}
	}
	if in.Current == ServerStopped {
		return ServerDecision{
			Valid:     in.Event == EvServerStop,
			NextState: ServerStopped,
		}
	}
	if in.Event == EvServerStop {
		return ServerDecision{
			Valid:          true,
			NextState:      ServerStopped,
			DetachSessions: true,
		}
	}

	switch in.Current {
	case ServerStarting:
		switch in.Event {
		case EvServerHandshakeOK:
			return ServerDecision{Valid: true, NextState: ServerReady, AttemptOp: AttemptReset}
		case EvServerHandshakeFail, EvServerCrash:
			return serverRestartOrStop(in.Attempts, in.MaxAttempts)
		case EvServerDegrade, EvServerRecover, EvServerRetryTimer, EvServerStop, EvServerReapComplete:
			return ServerDecision{NextState: ServerStarting}
		}
	case ServerReady:
		switch in.Event {
		case EvServerDegrade:
			return ServerDecision{Valid: true, NextState: ServerDegraded}
		case EvServerCrash:
			return serverRestartOrStop(in.Attempts, in.MaxAttempts)
		case EvServerHandshakeOK, EvServerHandshakeFail, EvServerRecover, EvServerRetryTimer, EvServerStop, EvServerReapComplete:
			return ServerDecision{NextState: ServerReady}
		}
	case ServerDegraded:
		switch in.Event {
		case EvServerRecover:
			return ServerDecision{Valid: true, NextState: ServerReady, AttemptOp: AttemptReset}
		case EvServerCrash:
			return serverRestartOrStop(in.Attempts, in.MaxAttempts)
		case EvServerHandshakeOK, EvServerHandshakeFail, EvServerDegrade, EvServerRetryTimer, EvServerStop, EvServerReapComplete:
			return ServerDecision{NextState: ServerDegraded}
		}
	case ServerRestarting:
		switch in.Event {
		case EvServerRetryTimer:
			if in.MaxAttempts > 0 && in.Attempts <= in.MaxAttempts {
				return ServerDecision{Valid: true, NextState: ServerStarting}
			}
			return ServerDecision{Valid: true, NextState: ServerStopped}
		case EvServerReapComplete:
			return ServerDecision{Valid: true, NextState: ServerRestarting}
		case EvServerHandshakeOK, EvServerHandshakeFail, EvServerDegrade, EvServerRecover, EvServerCrash, EvServerStop:
			return ServerDecision{NextState: ServerRestarting}
		}
	case ServerStopped:
		return ServerDecision{NextState: ServerStopped}
	}
	return ServerDecision{NextState: ServerStopped}
}

func serverRestartOrStop(attempts, maxAttempts uint64) ServerDecision {
	if attempts < maxAttempts {
		return ServerDecision{
			Valid:          true,
			NextState:      ServerRestarting,
			DetachSessions: true,
			AttemptOp:      AttemptInc,
		}
	}
	return ServerDecision{
		Valid:          true,
		NextState:      ServerStopped,
		DetachSessions: true,
	}
}

// StepSession evaluates one session lifecycle transition with generation
// fencing, quarantine gating, and single_slot_native conflict exclusion.
func StepSession(in SessionInput) SessionDecision {
	if in.Current > SessionClosed || in.Event > EvSessionFence {
		return SessionDecision{NextState: SessionClosed}
	}
	if in.Current == SessionClosed {
		return SessionDecision{
			Valid:     in.Event == EvSessionClose || in.Event == EvSessionFence,
			NextState: SessionClosed,
		}
	}
	if in.Event == EvSessionClose {
		return SessionDecision{Valid: true, NextState: SessionClosed}
	}
	if in.Event == EvSessionFence {
		return SessionDecision{Valid: true, NextState: SessionClosed, Fenced: true}
	}
	if !in.GenMatch || in.Quarantined {
		return SessionDecision{
			Valid:     in.Event == EvSessionServerLost || in.Event == EvSessionResumeFail,
			NextState: SessionClosed,
			Fenced:    true,
		}
	}

	switch in.Current {
	case SessionActive:
		if in.Event == EvSessionServerLost {
			return SessionDecision{Valid: true, NextState: SessionDetached}
		}
		return SessionDecision{NextState: SessionActive}
	case SessionDetached:
		switch in.Event {
		case EvSessionServerLost:
			return SessionDecision{Valid: true, NextState: SessionDetached}
		case EvSessionResumeStart:
			if !in.NativeConflict {
				return SessionDecision{Valid: true, NextState: SessionResuming}
			}
			return SessionDecision{NextState: SessionDetached}
		case EvSessionResumeOK, EvSessionResumeFail, EvSessionClose, EvSessionFence:
			return SessionDecision{NextState: SessionDetached}
		}
	case SessionResuming:
		switch in.Event {
		case EvSessionServerLost, EvSessionResumeFail:
			return SessionDecision{Valid: true, NextState: SessionDetached}
		case EvSessionResumeOK:
			if !in.NativeConflict {
				return SessionDecision{Valid: true, NextState: SessionActive}
			}
			return SessionDecision{NextState: SessionDetached}
		case EvSessionResumeStart, EvSessionClose, EvSessionFence:
			return SessionDecision{NextState: SessionResuming}
		}
	case SessionClosed:
		return SessionDecision{NextState: SessionClosed}
	}
	return SessionDecision{NextState: SessionClosed}
}

// StepTurn evaluates one turn lifecycle transition.
// It enforces terminal monotonicity, monotonic output commitment, concurrent
// cancel idempotency, and zero automatic replay.
func StepTurn(in TurnInput) TurnDecision {
	if in.Current > TurnLost || in.Event > EvTurnInterruptDone {
		return TurnDecision{
			NextState:     TurnLost,
			NextCommitted: true,
			FailApprovals: true,
		}
	}
	if in.Current.IsTerminal() {
		return TurnDecision{
			Valid:         in.Event == EvTurnCancel,
			NextState:     in.Current,
			NextCommitted: in.Committed,
		}
	}

	switch in.Event {
	case EvTurnServerLost:
		return TurnDecision{Valid: true, NextState: TurnLost, NextCommitted: in.Committed, FailApprovals: true}
	case EvTurnFail:
		return TurnDecision{Valid: true, NextState: TurnFailed, NextCommitted: in.Committed, FailApprovals: true}
	case EvTurnComplete:
		return TurnDecision{
			Valid:         true,
			NextState:     TurnCompleted,
			NextCommitted: in.Committed,
			FailApprovals: in.Current != TurnInterrupting,
		}
	case EvTurnCancel:
		return TurnDecision{
			Valid:         true,
			NextState:     TurnInterrupting,
			NextCommitted: in.Committed,
			FailApprovals: in.Current != TurnInterrupting,
		}
	case EvTurnFirstOutput:
		return TurnDecision{Valid: true, NextState: in.Current, NextCommitted: true}
	case EvTurnApprovalRequested:
		if in.Current == TurnInterrupting {
			return TurnDecision{NextState: TurnInterrupting, NextCommitted: in.Committed, FailApprovals: true}
		}
		return TurnDecision{Valid: true, NextState: TurnAwaitingApproval, NextCommitted: in.Committed}
	case EvTurnApprovalResolved:
		if in.Current == TurnAwaitingApproval {
			if in.PendingApprovals {
				return TurnDecision{Valid: true, NextState: TurnAwaitingApproval, NextCommitted: in.Committed}
			}
			return TurnDecision{Valid: true, NextState: TurnRunning, NextCommitted: in.Committed}
		}
		return TurnDecision{NextState: in.Current, NextCommitted: in.Committed}
	case EvTurnInterruptDone:
		if in.Current == TurnInterrupting {
			return TurnDecision{Valid: true, NextState: TurnCancelled, NextCommitted: in.Committed}
		}
		return TurnDecision{NextState: in.Current, NextCommitted: in.Committed}
	}
	return TurnDecision{NextState: TurnLost, NextCommitted: true, FailApprovals: true}
}

// CheckTurnDedup classifies a turn submission by existence and payload digest match.
func CheckTurnDedup(exists bool, digestMatch bool) DedupResult {
	if !exists {
		return DedupAcceptNew
	}
	if digestMatch {
		return DedupReturnExisting
	}
	return DedupRejectConflict
}

// CheckRequestDigest compares candidateDigest against existingDigest when exists is true.
func CheckRequestDigest(existingDigest [32]byte, exists bool, candidateDigest [32]byte) DedupResult {
	return CheckTurnDedup(exists, existingDigest == candidateDigest)
}

// AdmitAccount checks account eligibility across quarantine, generation, auth,
// profile-path overlap, and single_slot_native exclusivity.
func AdmitAccount(in AccountAdmitInput) AccountAdmitDecision {
	switch {
	case in.Mode > IsolationNative || in.AuthState > AuthLoggedOut:
		return AccountAdmitDecision{Reason: AdmitInvalidInput}
	case in.Quarantined:
		return AccountAdmitDecision{Reason: AdmitQuarantined}
	case !in.GenMatch:
		return AccountAdmitDecision{Reason: AdmitGenMismatch}
	case in.AuthState != AuthLoggedIn:
		return AccountAdmitDecision{Reason: AdmitNotLoggedIn}
	case in.PathOverlap:
		return AccountAdmitDecision{Reason: AdmitPathOverlap}
	case in.Mode == IsolationNative && in.NativeSlotTaken:
		return AccountAdmitDecision{Reason: AdmitSingleSlotNativeTaken}
	default:
		return AccountAdmitDecision{Allowed: true, Reason: AdmitOK}
	}
}
