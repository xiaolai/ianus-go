package runtime

import (
	"context"
	"encoding/json"

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/journal"
	"github.com/xiaolai/ianus-go/pkg/state"
)

// ReplayEvidence classifies how completely a turn outcome was reconstructed from L0+L1.
type ReplayEvidence string

const (
	ReplayEvidenceComplete     ReplayEvidence = "complete"
	ReplayEvidenceMetadataOnly ReplayEvidence = "metadata_only"
	ReplayEvidenceInsufficient ReplayEvidence = "insufficient_evidence"
)

// ReconstructedTurnOutcome reports a turn outcome reconstructed strictly from L0+L1 envelopes.
type ReconstructedTurnOutcome struct {
	TurnID           string                        `json:"turn_id"`
	SessionID        string                        `json:"session_id,omitempty"`
	State            state.TurnState               `json:"state"`
	Status           string                        `json:"status,omitempty"`
	StopReason       string                        `json:"stop_reason,omitempty"`
	OutputSource     dialect.OutputSource          `json:"output_source,omitempty"`
	OutputItemID     string                        `json:"output_item_id,omitempty"`
	Output           string                        `json:"output,omitempty"`
	OutputBytes      int64                         `json:"output_bytes,omitempty"`
	OutputTruncated  bool                          `json:"output_truncated,omitempty"`
	SummaryTruncated bool                          `json:"summary_truncated,omitempty"`
	ErrorCode        string                        `json:"error_code,omitempty"`
	Error            string                        `json:"error,omitempty"`
	Conflict         *dialect.OutputConflictDetail `json:"conflict,omitempty"`
	Evidence         ReplayEvidence                `json:"evidence"`
	Redacted         bool                          `json:"redacted"`
}

type terminalOutcomePayload struct {
	OutcomeV         int                           `json:"outcome_v"`
	State            *state.TurnState              `json:"state"`
	Status           string                        `json:"status"`
	StopReason       string                        `json:"stop_reason"`
	OutputSource     dialect.OutputSource          `json:"output_source"`
	OutputItemID     string                        `json:"output_item_id"`
	OutputBytes      int64                         `json:"output_bytes"`
	OutputTruncated  bool                          `json:"output_truncated"`
	SummaryTruncated bool                          `json:"summary_truncated"`
	ErrorCode        string                        `json:"error_code"`
	Error            string                        `json:"error"`
	Conflict         *dialect.OutputConflictDetail `json:"conflict"`
}

type completedMsgPayload struct {
	ItemID      string               `json:"itemId"`
	Text        *string              `json:"text"`
	TextPresent bool                 `json:"text_present"`
	Source      dialect.OutputSource `json:"source"`
}

type deltaMsgChunk struct {
	itemID string
	text   string
}

// ReconstructTurnOutcomeFromEnvelopes rebuilds a turn outcome strictly from
// L0+L1 envelopes matching turnID, ignoring L2 raw frames completely.
func ReconstructTurnOutcomeFromEnvelopes(turnID string, envs []activity.Envelope) ReconstructedTurnOutcome {
	var (
		sessionID string
		termEnv   *activity.Envelope
		completed = make(map[string]completedMsgPayload)
		lastComp  *completedMsgPayload
		deltas    []deltaMsgChunk
	)
	for i := range envs {
		env := &envs[i]
		if env.TurnID != turnID || env.Level > activity.LevelL1 {
			continue
		}
		if sessionID == "" && env.SessionID != "" {
			sessionID = env.SessionID
		}
		switch env.Level {
		case activity.LevelL0:
			switch env.Kind { //nolint:exhaustive // only terminal turn kinds seal outcome
			case activity.KindTurnCompleted, activity.KindTurnFailed, activity.KindTurnCancelled, activity.KindTurnLost:
				termEnv = env
			default:
			}
		case activity.LevelL1:
			switch env.Kind { //nolint:exhaustive // only message completion and delta contribute body
			case activity.KindMessageCompleted:
				var p completedMsgPayload
				if json.Unmarshal(env.Payload, &p) == nil {
					completed[p.ItemID] = p
					cp := p
					lastComp = &cp
				}
			case activity.KindMessageDelta:
				var p struct {
					ItemID        string `json:"itemId"`
					SessionUpdate string `json:"sessionUpdate"`
					Delta         string `json:"delta"`
					Text          string `json:"text"`
					Content       struct {
						Text string `json:"text"`
					} `json:"content"`
				}
				if json.Unmarshal(env.Payload, &p) == nil {
					if p.SessionUpdate != "" && p.SessionUpdate != "agent_message_chunk" {
						continue
					}
					chunk := p.Delta
					if chunk == "" {
						chunk = p.Text
					}
					if chunk == "" {
						chunk = p.Content.Text
					}
					if chunk != "" {
						deltas = append(deltas, deltaMsgChunk{itemID: p.ItemID, text: chunk})
					}
				}
			default:
			}
		case activity.LevelL2:
		}
	}

	out := ReconstructedTurnOutcome{
		TurnID:    turnID,
		SessionID: sessionID,
		Evidence:  ReplayEvidenceInsufficient,
		Redacted:  true,
	}
	if termEnv == nil {
		return out
	}

	var tp terminalOutcomePayload
	if json.Unmarshal(termEnv.Payload, &tp) != nil {
		out.State = stateFromTerminalKind(termEnv.Kind)
		return out
	}
	if tp.State != nil {
		out.State = *tp.State
	} else {
		out.State = stateFromTerminalKind(termEnv.Kind)
	}
	out.ErrorCode = tp.ErrorCode
	out.Error = tp.Error
	if tp.OutcomeV < 1 {
		return out
	}

	out.Status = tp.Status
	out.StopReason = tp.StopReason
	out.OutputSource = tp.OutputSource
	out.OutputItemID = tp.OutputItemID
	out.OutputBytes = tp.OutputBytes
	out.OutputTruncated = tp.OutputTruncated
	out.SummaryTruncated = tp.SummaryTruncated
	out.Conflict = tp.Conflict

	switch out.OutputSource {
	case dialect.OutputConflict:
		out.State = state.TurnFailed
		out.Status = "failed"
		out.ErrorCode = "output_conflict"
		out.Output = ""
		out.OutputBytes = 0
		out.OutputTruncated = false
		out.Evidence = ReplayEvidenceComplete
	case dialect.OutputNone, "":
		out.Output = ""
		out.Evidence = ReplayEvidenceComplete
	case dialect.OutputVerified, dialect.OutputItemCompleted:
		msg, ok := completed[out.OutputItemID]
		if ok && msg.TextPresent && msg.Text != nil && msg.Source != dialect.OutputConflict {
			out.Output = *msg.Text
			out.Evidence = ReplayEvidenceComplete
		} else {
			out.Evidence = ReplayEvidenceMetadataOnly
		}
	case dialect.OutputDeltaOnly:
		buf := dialect.NewBoundedUTF8(dialect.MaxOutputBytes)
		matched := false
		for _, ch := range deltas {
			if out.OutputItemID != "" && ch.itemID != out.OutputItemID {
				continue
			}
			matched = true
			buf.WriteString(ch.text)
		}
		if matched || out.OutputBytes == 0 {
			out.Output = buf.String()
			out.Evidence = ReplayEvidenceComplete
		} else {
			out.Evidence = ReplayEvidenceMetadataOnly
		}
	case dialect.OutputResultFrame:
		var msg completedMsgPayload
		var ok bool
		if out.OutputItemID != "" {
			msg, ok = completed[out.OutputItemID]
		} else if lastComp != nil {
			msg, ok = *lastComp, true
		}
		if ok && msg.TextPresent && msg.Text != nil && msg.Source != dialect.OutputConflict {
			out.Output = *msg.Text
			out.Evidence = ReplayEvidenceComplete
		} else {
			out.Evidence = ReplayEvidenceMetadataOnly
		}
	default:
		out.Evidence = ReplayEvidenceMetadataOnly
	}
	if out.Output != "" {
		out.Output = activity.RedactText(out.Output)
	}
	return out
}

// ReconstructTurnOutcome reads a turn's L0+L1 journal envelopes and reconstructs
// its outcome without depending on L2 raw frames.
func (rt *Runtime) ReconstructTurnOutcome(ctx context.Context, turnID string) (ReconstructedTurnOutcome, error) {
	rec, err := rt.store.GetTurn(ctx, turnID)
	if err != nil {
		return ReconstructedTurnOutcome{}, err
	}
	jf := journal.ActivityFilter{
		SessionID: rec.SessionID,
		TurnID:    turnID,
		MaxLevel:  journal.LevelPtr(uint8(activity.LevelL1)),
	}
	var envs []activity.Envelope
	var cursor int64
	for {
		page, err := rt.store.ReadFrom(ctx, cursor, jf, journal.DefaultReadLimit)
		if err != nil {
			return ReconstructedTurnOutcome{}, err
		}
		for _, row := range page {
			envs = append(envs, envFromJournal(row))
		}
		if len(page) < journal.DefaultReadLimit {
			break
		}
		cursor = page[len(page)-1].Seq
	}
	out := ReconstructTurnOutcomeFromEnvelopes(turnID, envs)
	if rt.redactor != nil && out.Output != "" {
		out.Output = rt.redactor.RedactText(out.Output)
	}
	if out.SessionID == "" {
		out.SessionID = rec.SessionID
	}
	if out.Evidence == ReplayEvidenceInsufficient && out.State == 0 {
		out.State = state.TurnState(rec.State)
	}
	return out, nil
}

func stateFromTerminalKind(kind activity.Kind) state.TurnState {
	switch kind { //nolint:exhaustive // maps terminal activity kinds to turn states
	case activity.KindTurnCompleted:
		return state.TurnCompleted
	case activity.KindTurnFailed:
		return state.TurnFailed
	case activity.KindTurnCancelled:
		return state.TurnCancelled
	case activity.KindTurnLost:
		return state.TurnLost
	default:
		return state.TurnFailed
	}
}
