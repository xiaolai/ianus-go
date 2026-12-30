//go:build !unix && !windows

package ipc

import "context"

// Server is unsupported on non-Unix platforms until platform transport is wired.
type Server struct {
	addr string
}

// CheckServerSocket returns ErrUnsupportedPlatform on non-Unix platforms.
func CheckServerSocket(context.Context, string) error {
	return ErrUnsupportedPlatform
}

// NewServer fails closed with ErrUnsupportedPlatform on non-Unix platforms.
func NewServer(cfg ServerConfig) (*Server, error) {
	return nil, ErrUnsupportedPlatform
}

// Addr returns the configured socket path.
func (s *Server) Addr() string { return s.addr }

// Listen returns ErrUnsupportedPlatform on non-Unix platforms.
func (s *Server) Listen(context.Context) error { return ErrUnsupportedPlatform }

// ListenAndServe returns ErrUnsupportedPlatform on non-Unix platforms.
func (s *Server) ListenAndServe(context.Context) error { return ErrUnsupportedPlatform }

// Serve returns ErrUnsupportedPlatform on non-Unix platforms.
func (s *Server) Serve(context.Context) error { return ErrUnsupportedPlatform }

// Close is a no-op on non-Unix platforms.
func (s *Server) Close() error { return nil }

// Client is unsupported on non-Unix platforms until platform transport is wired.
type Client struct{}

// Subscription is unsupported on non-Unix platforms.
type Subscription struct{}

// Dial fails closed with ErrUnsupportedPlatform on non-Unix platforms.
func Dial(context.Context, string, ...ClientOption) (*Client, error) {
	return nil, ErrUnsupportedPlatform
}

// Ping returns ErrUnsupportedPlatform on non-Unix platforms.
func (c *Client) Ping(context.Context) (PingResult, error) {
	return PingResult{}, ErrUnsupportedPlatform
}

// PS returns ErrUnsupportedPlatform on non-Unix platforms.
func (c *Client) PS(context.Context) (PSResult, error) {
	return PSResult{}, ErrUnsupportedPlatform
}

// Probe returns ErrUnsupportedPlatform on non-Unix platforms.
func (c *Client) Probe(context.Context, ProbeRequest) (ProbeResult, error) {
	return ProbeResult{}, ErrUnsupportedPlatform
}

// CancelTurn returns ErrUnsupportedPlatform on non-Unix platforms.
func (c *Client) CancelTurn(context.Context, string) (CancelTurnResult, error) {
	return CancelTurnResult{}, ErrUnsupportedPlatform
}

// RunTurn returns ErrUnsupportedPlatform on non-Unix platforms.
func (c *Client) RunTurn(context.Context, RunTurnRequest) (RunTurnResult, error) {
	return RunTurnResult{}, ErrUnsupportedPlatform
}

// Subscribe returns ErrUnsupportedPlatform on non-Unix platforms.
func (c *Client) Subscribe(context.Context, SubscribeRequest) (*Subscription, error) {
	return nil, ErrUnsupportedPlatform
}

// Close returns nil on non-Unix platforms.
func (c *Client) Close() error { return nil }

// Messages returns nil on non-Unix platforms.
func (s *Subscription) Messages() <-chan StreamMessage { return nil }

// Err returns ErrUnsupportedPlatform on non-Unix platforms.
func (s *Subscription) Err() error { return ErrUnsupportedPlatform }

// Close returns nil on non-Unix platforms.
func (s *Subscription) Close() error { return nil }
