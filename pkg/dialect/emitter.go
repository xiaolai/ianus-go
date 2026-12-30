package dialect

import (
	"bytes"
	"encoding/json"
	"io"
	"regexp"
	"strings"
	"time"

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/state"
)

var (
	diagEmailFieldRe = regexp.MustCompile(`(?i)("email"\s*:\s*")([^"\\]+)`)
	diagEmailAddrRe  = regexp.MustCompile(`(?i)\b[A-Z0-9._%+\-]+@[A-Z0-9.\-]+\.[A-Z]{2,}\b`)
)

// Emitter formats, redacts, and forwards L0/L1/L2 envelopes to an EventSink.
type Emitter struct {
	serverID      string
	accountID     string
	provider      Provider
	dialectID     DialectID
	redactor      *activity.Redactor
	clock         state.Clock
	sink          EventSink
	onProtocolErr func(err error, raw json.RawMessage)
}

// NewEmitter constructs an Emitter with safe defaults for redactor and clock.
func NewEmitter(provider Provider, dialectID DialectID, cb Callbacks, opts AttachOptions) *Emitter {
	red := opts.Redactor
	if red == nil {
		red = activity.NewRedactor()
	}
	return &Emitter{
		serverID:      opts.ServerID,
		accountID:     opts.AccountID,
		provider:      provider,
		dialectID:     dialectID,
		redactor:      red,
		clock:         opts.Clock,
		sink:          cb.Sink,
		onProtocolErr: cb.OnProtocolErr,
	}
}

// RawFrame emits a redacted L2 raw.frame envelope verbatim.
func (e *Emitter) RawFrame(sessionID, turnID, dir string, raw json.RawMessage) {
	if e == nil || e.sink == nil {
		return
	}
	payload, _ := json.Marshal(struct {
		Direction string `json:"direction"`
	}{Direction: dir})
	env := activity.Envelope{
		TS:        e.now(),
		ServerID:  e.serverID,
		SessionID: sessionID,
		TurnID:    turnID,
		AccountID: e.accountID,
		Provider:  string(e.provider),
		Dialect:   string(e.dialectID),
		Level:     activity.LevelL2,
		Kind:      activity.KindRawFrame,
		Payload:   payload,
		Raw:       CloneRaw(raw),
	}
	e.sink.Emit(e.redactor.RedactEnvelope(env))
}

// Event marshals payload, redacts the envelope, and emits it at level and kind.
func (e *Emitter) Event(level activity.Level, kind activity.Kind, sessionID, turnID string, payload any, raw json.RawMessage) {
	if e == nil || e.sink == nil {
		return
	}
	var rawPayload json.RawMessage
	if payload != nil {
		if b, err := json.Marshal(payload); err == nil {
			rawPayload = b
		}
	}
	env := activity.Envelope{
		TS:        e.now(),
		ServerID:  e.serverID,
		SessionID: sessionID,
		TurnID:    turnID,
		AccountID: e.accountID,
		Provider:  string(e.provider),
		Dialect:   string(e.dialectID),
		Level:     level,
		Kind:      kind,
		Payload:   rawPayload,
		Raw:       CloneRaw(raw),
	}
	e.sink.Emit(e.redactor.RedactEnvelope(env))
}

// ProtocolErr records a non-fatal framing or schema-drift error as an L0
// diagnostic envelope and notifies OnProtocolErr with redacted raw bytes.
func (e *Emitter) ProtocolErr(sessionID, turnID string, err error, raw json.RawMessage) {
	if e == nil || err == nil {
		return
	}
	redRaw := e.redactor.RedactJSON(ScrubEmailFields(CloneRaw(raw)))
	if e.sink != nil {
		e.Event(activity.LevelL0, activity.KindDiagnosticStderr, sessionID, turnID, struct {
			Error string `json:"error"`
		}{Error: err.Error()}, redRaw)
	}
	if e.onProtocolErr != nil {
		e.onProtocolErr(err, redRaw)
	}
}

// ScrubEmailFields recursively redacts email fields in valid JSON payloads and
// falls back to regex email scrubbing for malformed diagnostic frames.
func ScrubEmailFields(raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 {
		return raw
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return raw
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var val any
	if err := dec.Decode(&val); err != nil {
		return scrubEmailText(raw)
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return scrubEmailText(raw)
	}
	if !redactEmailValue(val) {
		return raw
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(val); err != nil {
		return scrubEmailText(raw)
	}
	return json.RawMessage(bytes.TrimSuffix(buf.Bytes(), []byte("\n")))
}

func scrubEmailText(raw json.RawMessage) json.RawMessage {
	out := diagEmailFieldRe.ReplaceAllString(string(raw), "${1}"+activity.RedactedPlaceholder)
	out = diagEmailAddrRe.ReplaceAllString(out, activity.RedactedPlaceholder)
	return json.RawMessage(out)
}

func redactEmailValue(v any) bool {
	changed := false
	switch x := v.(type) {
	case map[string]any:
		for k, elem := range x {
			if strings.EqualFold(k, "email") {
				if s, ok := elem.(string); ok && s != "" && s != activity.RedactedPlaceholder {
					x[k] = activity.RedactedPlaceholder
					changed = true
				}
				continue
			}
			if redactEmailValue(elem) {
				changed = true
			}
		}
	case []any:
		for _, elem := range x {
			if redactEmailValue(elem) {
				changed = true
			}
		}
	}
	return changed
}

func (e *Emitter) now() time.Time {
	if e.clock != nil {
		return e.clock.Now().UTC()
	}
	return time.Now().UTC()
}

// CloneRaw returns a detached copy of b, preserving nil vs empty distinction.
func CloneRaw(b []byte) json.RawMessage {
	if b == nil {
		return nil
	}
	cp := make([]byte, len(b))
	copy(cp, b)
	return json.RawMessage(cp)
}

// ResolveBinary returns override trimmed when non-empty, otherwise fallback.
func ResolveBinary(override, fallback string) string {
	if trimmed := strings.TrimSpace(override); trimmed != "" {
		return trimmed
	}
	return fallback
}

// CopyEnv returns a shallow copy of env so callers cannot mutate profile state.
func CopyEnv(env []string) []string {
	if env == nil {
		return nil
	}
	cp := make([]string, len(env))
	copy(cp, env)
	return cp
}

// ClientIdentity returns configured client name/version with defaults.
func ClientIdentity(opts AttachOptions) (name, version string) {
	name = strings.TrimSpace(opts.ClientName)
	if name == "" {
		name = DefaultClientName
	}
	version = strings.TrimSpace(opts.ClientVersion)
	if version == "" {
		version = DefaultClientVersion
	}
	return name, version
}
