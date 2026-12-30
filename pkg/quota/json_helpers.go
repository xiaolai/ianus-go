package quota

import (
	"bytes"
	"encoding/json"
	"io"
	"strconv"
	"strings"
	"time"
)

// ParseResetTimeJSON decodes a raw JSON value strictly as a reset timestamp.
func ParseResetTimeJSON(raw json.RawMessage) *time.Time {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return nil
	}
	if raw[0] == '"' {
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return nil
		}
		return parseResetTimeString(s)
	}
	if raw[0] == 't' || raw[0] == 'f' {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var n json.Number
	if err := dec.Decode(&n); err != nil {
		return nil
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return nil
	}
	return ParseResetTime(n)
}

// StrictFloat decodes a JSON number strictly, rejecting booleans, strings, null,
// objects, arrays, trailing tokens, and non-finite values.
func StrictFloat(raw json.RawMessage) *float64 {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return nil
	}
	first := raw[0]
	if first != '-' && (first < '0' || first > '9') {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var num json.Number
	if err := dec.Decode(&num); err != nil {
		return nil
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return nil
	}
	f, err := num.Float64()
	if err != nil {
		return nil
	}
	return FiniteFloatPtr(f)
}

// StrictInt64 decodes an exact integer JSON number, rejecting booleans, strings,
// and trailing tokens.
func StrictInt64(raw json.RawMessage) *int64 {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return nil
	}
	first := raw[0]
	if first != '-' && (first < '0' || first > '9') {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var num json.Number
	if err := dec.Decode(&num); err != nil {
		return nil
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return nil
	}
	v, err := num.Int64()
	if err != nil {
		return nil
	}
	return &v
}

// StrictBool decodes a JSON boolean strictly, preserving null vs false.
func StrictBool(raw json.RawMessage) *bool {
	raw = bytes.TrimSpace(raw)
	if bytes.Equal(raw, []byte("true")) {
		v := true
		return &v
	}
	if bytes.Equal(raw, []byte("false")) {
		v := false
		return &v
	}
	return nil
}

// StrictString decodes a non-empty trimmed JSON string, else nil.
func StrictString(raw json.RawMessage) *string {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || raw[0] != '"' {
		return nil
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return nil
	}
	s = strings.TrimSpace(s)
	if s == "" {
		return nil
	}
	return &s
}

func parseUnsignedDecimal(raw json.RawMessage) *float64 {
	s := StrictString(raw)
	if s == nil || len(*s) == 0 {
		return nil
	}
	dots := 0
	digits := 0
	for i := 0; i < len(*s); i++ {
		c := (*s)[i]
		if c >= '0' && c <= '9' {
			digits++
		} else if c == '.' && dots == 0 {
			dots++
		} else {
			return nil
		}
	}
	if digits == 0 {
		return nil
	}
	f, err := strconv.ParseFloat(*s, 64)
	if err != nil || f < 0 {
		return nil
	}
	return FiniteFloatPtr(f)
}

func normalizePlan(s *string) *string {
	if s == nil {
		return nil
	}
	v := strings.TrimSpace(*s)
	if v == "" || strings.EqualFold(v, "unknown") {
		return nil
	}
	return &v
}

func isNonNullJSON(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	return len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null"))
}

func firstNonNilBool(msgs ...json.RawMessage) *bool {
	for _, m := range msgs {
		if b := StrictBool(m); b != nil {
			return b
		}
	}
	return nil
}

func firstNonNilInt64(msgs ...json.RawMessage) *int64 {
	for _, m := range msgs {
		if v := StrictInt64(m); v != nil {
			return v
		}
	}
	return nil
}

func firstNonNilString(msgs ...json.RawMessage) *string {
	for _, m := range msgs {
		if s := StrictString(m); s != nil {
			return s
		}
	}
	return nil
}
