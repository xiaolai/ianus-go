package rpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
)

// IDKind identifies the JSON type of a JSON-RPC request/response ID.
type IDKind uint8

const (
	IDNone   IDKind = 0
	IDInt    IDKind = 1
	IDString IDKind = 2
)

// ID preserves integer 1 vs string "1" distinctly on both wire and map keys.
type ID struct {
	Kind IDKind
	Int  int64
	Str  string
}

// IntID constructs an integer JSON-RPC ID.
func IntID(v int64) ID {
	return ID{Kind: IDInt, Int: v}
}

// StringID constructs a string JSON-RPC ID.
func StringID(v string) ID {
	return ID{Kind: IDString, Str: v}
}

// MarshalJSON encodes ID as a JSON integer, JSON string, or null when IDNone.
func (id ID) MarshalJSON() ([]byte, error) {
	switch id.Kind {
	case IDNone:
		return []byte("null"), nil
	case IDInt:
		return strconv.AppendInt(nil, id.Int, 10), nil
	case IDString:
		return json.Marshal(id.Str)
	default:
		return nil, fmt.Errorf("%w: unknown id kind %d", ErrInvalidJSON, id.Kind)
	}
}

// UnmarshalJSON decodes a JSON-RPC ID (integer, string, or null) while rejecting
// fractional numbers, booleans, objects, and arrays.
func (id *ID) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || !json.Valid(trimmed) {
		return ErrInvalidJSON
	}
	if bytes.Equal(trimmed, []byte("null")) {
		*id = ID{Kind: IDNone}
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidJSON, err)
		}
		*id = StringID(s)
		return nil
	}
	if trimmed[0] == '+' {
		return ErrInvalidJSON
	}
	v, err := strconv.ParseInt(string(trimmed), 10, 64)
	if err != nil {
		return fmt.Errorf("%w: invalid id %q", ErrInvalidJSON, string(trimmed))
	}
	*id = IntID(v)
	return nil
}

// String returns the canonical textual representation of the ID.
func (id ID) String() string {
	switch id.Kind {
	case IDInt:
		return strconv.FormatInt(id.Int, 10)
	case IDString:
		return id.Str
	case IDNone:
		return ""
	default:
		return ""
	}
}

// Direction distinguishes outbound client->server frames from inbound server->client frames.
type Direction uint8

const (
	ClientToServer Direction = 0
	ServerToClient Direction = 1
)

// CorrelationKey uniquely identifies an in-flight RPC by direction and typed ID.
type CorrelationKey struct {
	Direction Direction
	ID        ID
}

// CodecMode controls inbound JSON-RPC version field validation.
type CodecMode uint8

const (
	// StrictJSONRPC2 requires "jsonrpc":"2.0" on inbound frames (agy, grok).
	StrictJSONRPC2 CodecMode = 0
	// AllowOmittedVersion accepts frames omitting "jsonrpc" and ignores unknown
	// top-level metadata such as emittedAtMs/trace (codex 0.180.0).
	AllowOmittedVersion CodecMode = 1
)

// Standard JSON-RPC 2.0 + ACP/Codex error codes.
const (
	CodeParseError       = -32700
	CodeInvalidRequest   = -32600 // note: codex 0.180.0 uses this for unknown method
	CodeMethodNotFound   = -32601
	CodeInvalidParams    = -32602
	CodeInternalError    = -32603
	CodeRequestCancelled = -32800
	CodeAuthRequired     = -32000 // agy 1.6.5 & grok 2.0.31
	CodeResourceNotFound = -32002
)

// RPCError represents a JSON-RPC 2.0 error object returned by a peer.
type RPCError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

// Error implements the error interface.
func (e *RPCError) Error() string {
	if e == nil {
		return "<nil>"
	}
	return fmt.Sprintf("rpc error %d: %s", e.Code, e.Message)
}

// IncomingRequest is a decoded server->client JSON-RPC request.
type IncomingRequest struct {
	ID     ID
	Method string
	Params json.RawMessage
	Raw    json.RawMessage
}

// IncomingNotification is a decoded server->client JSON-RPC notification.
type IncomingNotification struct {
	Method string
	Params json.RawMessage
	Raw    json.RawMessage
}

// RequestHandler handles an inbound server->client request and returns either a
// result value or an *RPCError.
type RequestHandler func(ctx context.Context, req IncomingRequest) (any, *RPCError)

// NotificationHandler handles an inbound server->client notification.
type NotificationHandler func(n IncomingNotification)

// FrameObserver observes raw valid JSON frames in wire order.
type FrameObserver func(dir Direction, raw json.RawMessage)

// MalformedHandler observes rejected frames or protocol violations without closing Conn.
type MalformedHandler func(err error, raw json.RawMessage)

// ConnOptions configures a Conn created by NewConn.
type ConnOptions struct {
	CodecMode        CodecMode
	MaxFrameBytes    int // default DefaultMaxFrameBytes
	MaxJSONDepth     int // default DefaultMaxJSONDepth
	InboundQueueSize int // default 64 (bounded; never spawns unbounded goroutines)
	InboundWorkers   int // default 8 (allows parallel reverse approval handling)
	WriteQueueSize   int // default 64
	OnRequest        RequestHandler
	OnNotification   NotificationHandler
	OnFrame          FrameObserver    // receives every raw inbound/outbound frame
	OnMalformed      MalformedHandler // receives ErrFrameTooLarge/ErrDepthExceeded/ErrInvalidJSON; Conn stays alive
}

var (
	// ErrConnClosed is returned when an operation targets a closed Conn.
	ErrConnClosed = errors.New("rpc: connection closed")
	// ErrDuplicateID is returned or reported when an active correlation key collides.
	ErrDuplicateID = errors.New("rpc: duplicate in-flight correlation id")
	// ErrWriteQueueFull is returned when the bounded outbound write queue is full.
	ErrWriteQueueFull = errors.New("rpc: write queue full")
	// ErrUnmatchedResponse is reported to OnMalformed for unknown or duplicate response IDs.
	ErrUnmatchedResponse = errors.New("rpc: unmatched response id")
	// ErrInboundQueueFull is reported to OnMalformed when the bounded inbound request queue is full.
	ErrInboundQueueFull = errors.New("rpc: inbound request queue full")
)
