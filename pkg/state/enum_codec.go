package state

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
)

// ParseServerState parses a canonical snake_case ServerState name.
func ParseServerState(s string) (ServerState, error) {
	switch s {
	case "starting":
		return ServerStarting, nil
	case "ready":
		return ServerReady, nil
	case "degraded":
		return ServerDegraded, nil
	case "restarting":
		return ServerRestarting, nil
	case "stopped":
		return ServerStopped, nil
	default:
		return 0, fmt.Errorf("state: invalid ServerState %q", s)
	}
}

// MarshalText implements encoding.TextMarshaler.
func (s ServerState) MarshalText() ([]byte, error) {
	switch s {
	case ServerStarting, ServerReady, ServerDegraded, ServerRestarting, ServerStopped:
		return []byte(s.String()), nil
	default:
		return nil, fmt.Errorf("state: invalid ServerState(%d)", s)
	}
}

// UnmarshalText implements encoding.TextUnmarshaler.
func (s *ServerState) UnmarshalText(text []byte) error {
	v, err := ParseServerState(string(text))
	if err != nil {
		return err
	}
	*s = v
	return nil
}

// UnmarshalJSON accepts both canonical JSON strings and legacy integer values 0..4.
func (s *ServerState) UnmarshalJSON(data []byte) error {
	return unmarshalEnumJSON(data, ServerStopped, ParseServerState, "ServerState", s)
}

// ParseSessionState parses a canonical snake_case SessionState name.
func ParseSessionState(s string) (SessionState, error) {
	switch s {
	case "active":
		return SessionActive, nil
	case "detached":
		return SessionDetached, nil
	case "resuming":
		return SessionResuming, nil
	case "closed":
		return SessionClosed, nil
	default:
		return 0, fmt.Errorf("state: invalid SessionState %q", s)
	}
}

// MarshalText implements encoding.TextMarshaler.
func (s SessionState) MarshalText() ([]byte, error) {
	switch s {
	case SessionActive, SessionDetached, SessionResuming, SessionClosed:
		return []byte(s.String()), nil
	default:
		return nil, fmt.Errorf("state: invalid SessionState(%d)", s)
	}
}

// UnmarshalText implements encoding.TextUnmarshaler.
func (s *SessionState) UnmarshalText(text []byte) error {
	v, err := ParseSessionState(string(text))
	if err != nil {
		return err
	}
	*s = v
	return nil
}

// UnmarshalJSON accepts both canonical JSON strings and legacy integer values 0..3.
func (s *SessionState) UnmarshalJSON(data []byte) error {
	return unmarshalEnumJSON(data, SessionClosed, ParseSessionState, "SessionState", s)
}

// ParseTurnState parses a canonical snake_case TurnState name.
func ParseTurnState(s string) (TurnState, error) {
	switch s {
	case "running":
		return TurnRunning, nil
	case "awaiting_approval":
		return TurnAwaitingApproval, nil
	case "interrupting":
		return TurnInterrupting, nil
	case "completed":
		return TurnCompleted, nil
	case "failed":
		return TurnFailed, nil
	case "cancelled":
		return TurnCancelled, nil
	case "lost":
		return TurnLost, nil
	default:
		return 0, fmt.Errorf("state: invalid TurnState %q", s)
	}
}

// MarshalText implements encoding.TextMarshaler.
func (t TurnState) MarshalText() ([]byte, error) {
	switch t {
	case TurnRunning, TurnAwaitingApproval, TurnInterrupting, TurnCompleted, TurnFailed, TurnCancelled, TurnLost:
		return []byte(t.String()), nil
	default:
		return nil, fmt.Errorf("state: invalid TurnState(%d)", t)
	}
}

// UnmarshalText implements encoding.TextUnmarshaler.
func (t *TurnState) UnmarshalText(text []byte) error {
	v, err := ParseTurnState(string(text))
	if err != nil {
		return err
	}
	*t = v
	return nil
}

// UnmarshalJSON accepts both canonical JSON strings and legacy integer values 0..6.
func (t *TurnState) UnmarshalJSON(data []byte) error {
	return unmarshalEnumJSON(data, TurnLost, ParseTurnState, "TurnState", t)
}

// ParseIsolationMode parses a canonical snake_case IsolationMode name.
func ParseIsolationMode(s string) (IsolationMode, error) {
	switch s {
	case "isolated":
		return IsolationIsolated, nil
	case "native":
		return IsolationNative, nil
	default:
		return 0, fmt.Errorf("state: invalid IsolationMode %q", s)
	}
}

// MarshalText implements encoding.TextMarshaler.
func (m IsolationMode) MarshalText() ([]byte, error) {
	switch m {
	case IsolationIsolated, IsolationNative:
		return []byte(m.String()), nil
	default:
		return nil, fmt.Errorf("state: invalid IsolationMode(%d)", m)
	}
}

// UnmarshalText implements encoding.TextUnmarshaler.
func (m *IsolationMode) UnmarshalText(text []byte) error {
	v, err := ParseIsolationMode(string(text))
	if err != nil {
		return err
	}
	*m = v
	return nil
}

// UnmarshalJSON accepts both canonical JSON strings and legacy integer values 0..1.
func (m *IsolationMode) UnmarshalJSON(data []byte) error {
	return unmarshalEnumJSON(data, IsolationNative, ParseIsolationMode, "IsolationMode", m)
}

// ParseAuthState parses a canonical snake_case AuthState name.
func ParseAuthState(s string) (AuthState, error) {
	switch s {
	case "unknown":
		return AuthUnknown, nil
	case "logged_in":
		return AuthLoggedIn, nil
	case "expired":
		return AuthExpired, nil
	case "unverified":
		return AuthUnverified, nil
	case "logged_out":
		return AuthLoggedOut, nil
	default:
		return 0, fmt.Errorf("state: invalid AuthState %q", s)
	}
}

// MarshalText implements encoding.TextMarshaler.
func (a AuthState) MarshalText() ([]byte, error) {
	switch a {
	case AuthUnknown, AuthLoggedIn, AuthExpired, AuthUnverified, AuthLoggedOut:
		return []byte(a.String()), nil
	default:
		return nil, fmt.Errorf("state: invalid AuthState(%d)", a)
	}
}

// UnmarshalText implements encoding.TextUnmarshaler.
func (a *AuthState) UnmarshalText(text []byte) error {
	v, err := ParseAuthState(string(text))
	if err != nil {
		return err
	}
	*a = v
	return nil
}

// UnmarshalJSON accepts both canonical JSON strings and legacy integer values 0..4.
func (a *AuthState) UnmarshalJSON(data []byte) error {
	return unmarshalEnumJSON(data, AuthLoggedOut, ParseAuthState, "AuthState", a)
}

func unmarshalEnumJSON[T ~uint8](data []byte, maxVal T, parse func(string) (T, error), typeName string, dst *T) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return fmt.Errorf("state: empty %s JSON", typeName)
	}
	if bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return fmt.Errorf("state: invalid %s JSON string: %w", typeName, err)
		}
		v, err := parse(s)
		if err != nil {
			return err
		}
		*dst = v
		return nil
	}
	n, err := strconv.ParseUint(string(trimmed), 10, 8)
	if err != nil || n > uint64(maxVal) {
		return fmt.Errorf("state: invalid %s JSON value %s", typeName, string(trimmed))
	}
	*dst = T(n)
	return nil
}
