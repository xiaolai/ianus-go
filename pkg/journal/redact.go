package journal

import (
	"bytes"
	"encoding/json"
	"io"
	"strings"

	"github.com/xiaolai/ianus-go/pkg/activity"
)

var sensitiveJSONKeys = map[string]struct{}{
	"access_token":         {},
	"refresh_token":        {},
	"id_token":             {},
	"api_key":              {},
	"apikey":               {},
	"authorization":        {},
	"password":             {},
	"secret":               {},
	"token":                {},
	"cookie":               {},
	"auth_token":           {},
	"anthropic_auth_token": {},
	"x_api_key":            {},
	"client_secret":        {},
	"private_key":          {},
	"bearer_token":         {},
}

func isSensitiveJSONKey(k string) bool {
	norm := strings.ToLower(strings.ReplaceAll(strings.TrimSpace(k), "-", "_"))
	_, ok := sensitiveJSONKeys[norm]
	return ok
}

// redactText applies any caller-injected dynamic secret scrubber first (for
// exact-literal custom tokens without known prefixes), then unconditionally
// runs pkg/activity.RedactText (idempotent defense-in-depth).
func redactText(s string, custom RedactFunc) string {
	if s == "" {
		return ""
	}
	if custom != nil {
		s = custom(s)
	}
	return activity.RedactText(s)
}

func redactActivity(rec ActivityRecord, custom RedactFunc) ActivityRecord {
	rec.ServerID = redactText(rec.ServerID, custom)
	rec.SessionID = redactText(rec.SessionID, custom)
	rec.TurnID = redactText(rec.TurnID, custom)
	rec.AccountID = redactText(rec.AccountID, custom)
	rec.Provider = redactText(rec.Provider, custom)
	rec.Dialect = redactText(rec.Dialect, custom)
	rec.Kind = redactText(rec.Kind, custom)
	rec.Payload = redactJSON(rec.Payload, custom)
	rec.Raw = redactJSON(rec.Raw, custom)
	rec.Redacted = true
	return rec
}

func redactJSON(raw json.RawMessage, custom RedactFunc) json.RawMessage {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()

	var val any
	if err := dec.Decode(&val); err != nil {
		return encodeJSONString(redactText(string(trimmed), custom))
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		// Reject trailing unparsed bytes after the first JSON value by scrubbing
		// the entire payload as plain text.
		return encodeJSONString(redactText(string(trimmed), custom))
	}
	scrubbed := scrubValue(val, custom)
	encoded, err := encodeJSONNoEscape(scrubbed)
	if err != nil {
		return encodeJSONString(redactText(string(trimmed), custom))
	}
	return encoded
}

func scrubValue(v any, custom RedactFunc) any {
	switch x := v.(type) {
	case string:
		return redactText(x, custom)
	case []any:
		out := make([]any, len(x))
		for i, elem := range x {
			out[i] = scrubValue(elem, custom)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, elem := range x {
			sk := redactText(k, custom)
			if isSensitiveJSONKey(k) {
				out[sk] = scrubSensitiveValue(elem, custom)
				continue
			}
			out[sk] = scrubValue(elem, custom)
		}
		return out
	default:
		return v
	}
}

func scrubSensitiveValue(v any, custom RedactFunc) any {
	switch x := v.(type) {
	case nil:
		return nil
	case []any:
		out := make([]any, len(x))
		for i, elem := range x {
			out[i] = scrubSensitiveValue(elem, custom)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, elem := range x {
			out[redactText(k, custom)] = scrubSensitiveValue(elem, custom)
		}
		return out
	default:
		return activity.RedactedPlaceholder
	}
}

func encodeJSONString(s string) json.RawMessage {
	encoded, err := encodeJSONNoEscape(s)
	if err != nil {
		return json.RawMessage(`"` + activity.RedactedPlaceholder + `"`)
	}
	return encoded
}

func encodeJSONNoEscape(v any) (json.RawMessage, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return json.RawMessage(bytes.TrimSuffix(buf.Bytes(), []byte("\n"))), nil
}
