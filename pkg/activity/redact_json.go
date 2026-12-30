package activity

import (
	"bytes"
	"encoding/json"
	"io"
	"strings"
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
	"session_id":           {},
	"session_token":        {},
	"auth_token":           {},
	"anthropic_auth_token": {},
	"x_api_key":            {},
	"client_secret":        {},
	"private_key":          {},
	"bearer_token":         {},
}

// IsSensitiveJSONKey reports whether k matches the canonical sensitive JSON key
// set (case-insensitive, '-' normalized to '_', plus any lgm_* prefix).
func IsSensitiveJSONKey(k string) bool {
	norm := strings.ToLower(strings.ReplaceAll(strings.TrimSpace(k), "-", "_"))
	if _, ok := sensitiveJSONKeys[norm]; ok {
		return true
	}
	return strings.HasPrefix(norm, "lgm_")
}

// RedactJSON scrubs secrets from a JSON payload while preserving valid JSON
// structure. Falls back to text redaction if raw is not a single JSON value.
func (r *Redactor) RedactJSON(raw json.RawMessage) json.RawMessage {
	if raw == nil {
		return nil
	}
	if len(raw) == 0 {
		return json.RawMessage{}
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return json.RawMessage(r.RedactBytes(raw))
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()

	var val any
	if err := dec.Decode(&val); err != nil {
		return json.RawMessage(r.RedactBytes(raw))
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return json.RawMessage(r.RedactBytes(raw))
	}

	scrubbed := r.scrubJSONValue(val)
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(scrubbed); err != nil {
		return json.RawMessage(r.RedactBytes(raw))
	}
	return json.RawMessage(bytes.TrimSuffix(buf.Bytes(), []byte("\n")))
}

func (r *Redactor) scrubJSONValue(v any) any {
	switch x := v.(type) {
	case string:
		return r.RedactText(x)
	case []any:
		out := make([]any, len(x))
		for i, elem := range x {
			out[i] = r.scrubJSONValue(elem)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, elem := range x {
			sk := r.RedactText(k)
			if IsSensitiveJSONKey(k) || IsSensitiveJSONKey(sk) {
				out[sk] = r.scrubSensitiveJSONValue(elem)
				continue
			}
			out[sk] = r.scrubJSONValue(elem)
		}
		return out
	default:
		return v
	}
}

func (r *Redactor) scrubSensitiveJSONValue(v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case []any:
		out := make([]any, len(x))
		for i, elem := range x {
			out[i] = r.scrubSensitiveJSONValue(elem)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, elem := range x {
			out[r.RedactText(k)] = r.scrubSensitiveJSONValue(elem)
		}
		return out
	default:
		return RedactedPlaceholder
	}
}
