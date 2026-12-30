package rpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"

	"github.com/coder/websocket"
)

const redactedToken = "[REDACTED]"

var (
	// ErrInvalidWebSocketURL is returned when DialWebSocket receives an invalid or non-ws/wss URL.
	ErrInvalidWebSocketURL = errors.New("rpc: invalid websocket url")
	// ErrInvalidHeader is returned when an auth or custom header contains unsafe characters or conflicts.
	ErrInvalidHeader = errors.New("rpc: invalid websocket header")
)

// WebSocketOptions configures DialWebSocket.
type WebSocketOptions struct {
	ConnOptions
	// BearerToken is sent as "Authorization: Bearer <token>" and redacted from errors.
	BearerToken string
	// Headers specifies additional HTTP handshake headers (e.g., custom capability-token headers).
	// Values for sensitive headers are redacted from error messages.
	Headers http.Header
	// HTTPClient optionally overrides the HTTP client used for the handshake.
	HTTPClient *http.Client
	// Subprotocols lists optional WebSocket subprotocols to negotiate.
	Subprotocols []string
}

// DialWebSocket opens a WebSocket connection restricted to ws/wss schemes,
// applies MaxFrameBytes via SetReadLimit, enforces NDJSON depth/JSON validation,
// serializes outbound writes, and returns a full-duplex *Conn.
func DialWebSocket(ctx context.Context, urlStr string, opts WebSocketOptions) (*Conn, error) {
	u, err := validateWebSocketURL(urlStr)
	if err != nil {
		return nil, err
	}
	hdr, secrets, err := buildWebSocketHeaders(u, opts)
	if err != nil {
		return nil, err
	}
	connOpts := opts.ConnOptions
	if connOpts.MaxFrameBytes <= 0 {
		connOpts.MaxFrameBytes = DefaultMaxFrameBytes
	}
	if connOpts.MaxJSONDepth <= 0 {
		connOpts.MaxJSONDepth = DefaultMaxJSONDepth
	}

	ws, resp, err := websocket.Dial(ctx, u.String(), &websocket.DialOptions{
		HTTPClient:   opts.HTTPClient,
		HTTPHeader:   hdr,
		Subprotocols: opts.Subprotocols,
	})
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		return nil, redactSecretsErr(err, secrets)
	}
	ws.SetReadLimit(int64(connOpts.MaxFrameBytes))

	stream := newWSStream(ws, connOpts.MaxFrameBytes, secrets)
	return NewConn(stream, connOpts), nil
}

func validateWebSocketURL(raw string) (*url.URL, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, fmt.Errorf("%w: empty url", ErrInvalidWebSocketURL)
	}
	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: parse failed", ErrInvalidWebSocketURL)
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "ws" && scheme != "wss" {
		return nil, fmt.Errorf("%w: unsupported scheme %q (expected ws or wss)", ErrInvalidWebSocketURL, u.Scheme)
	}
	if u.Host == "" {
		return nil, fmt.Errorf("%w: missing host", ErrInvalidWebSocketURL)
	}
	return u, nil
}

func buildWebSocketHeaders(u *url.URL, opts WebSocketOptions) (http.Header, []string, error) {
	var hdr http.Header
	if opts.Headers != nil {
		hdr = opts.Headers.Clone()
	} else {
		hdr = make(http.Header)
	}
	var secrets []string
	addSecret := func(v string) {
		v = strings.TrimSpace(v)
		if v == "" {
			return
		}
		secrets = append(secrets, v)
		if q := url.QueryEscape(v); q != v {
			secrets = append(secrets, q)
		}
		if p := url.PathEscape(v); p != v && p != url.QueryEscape(v) {
			secrets = append(secrets, p)
		}
	}

	if opts.BearerToken != "" {
		if strings.ContainsAny(opts.BearerToken, "\r\n") {
			return nil, nil, fmt.Errorf("%w: bearer token contains newline", ErrInvalidHeader)
		}
		if hdr.Get("Authorization") != "" {
			return nil, nil, fmt.Errorf("%w: BearerToken conflicts with Authorization header", ErrInvalidHeader)
		}
		hdr.Set("Authorization", "Bearer "+opts.BearerToken)
		addSecret(opts.BearerToken)
	}
	for k, vals := range hdr {
		if isSensitiveName(k) {
			for _, v := range vals {
				addSecret(v)
				if _, rest, ok := strings.Cut(v, " "); ok && rest != "" {
					addSecret(rest)
				}
			}
		}
	}
	if u.User != nil {
		if pw, ok := u.User.Password(); ok {
			addSecret(pw)
		}
	}
	for k, vals := range u.Query() {
		if isSensitiveName(k) {
			for _, v := range vals {
				addSecret(v)
			}
		}
	}

	sort.Slice(secrets, func(i, j int) bool {
		if len(secrets[i]) != len(secrets[j]) {
			return len(secrets[i]) > len(secrets[j])
		}
		return secrets[i] < secrets[j]
	})
	return hdr, secrets, nil
}

func isSensitiveName(name string) bool {
	lower := strings.ToLower(name)
	switch lower {
	case "authorization", "proxy-authorization", "cookie", "set-cookie":
		return true
	}
	for _, needle := range []string{"token", "auth", "secret", "apikey", "api-key", "api_key", "password", "key"} {
		if strings.Contains(lower, needle) {
			return true
		}
	}
	return false
}

func redactSecretsErr(err error, secrets []string) error {
	if err == nil || len(secrets) == 0 {
		return err
	}
	msg := err.Error()
	redacted := msg
	for _, s := range secrets {
		if s != "" && strings.Contains(redacted, s) {
			redacted = strings.ReplaceAll(redacted, s, redactedToken)
		}
	}
	if redacted == msg {
		return err
	}
	switch {
	case errors.Is(err, context.Canceled):
		return fmt.Errorf("%w: %s", context.Canceled, redacted)
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("%w: %s", context.DeadlineExceeded, redacted)
	case errors.Is(err, ErrFrameTooLarge):
		return fmt.Errorf("%w: %s", ErrFrameTooLarge, redacted)
	default:
		return errors.New(redacted)
	}
}

type wsStream struct {
	ws            *websocket.Conn
	maxFrameBytes int
	secrets       []string

	ctx       context.Context
	cancel    context.CancelFunc
	closeOnce sync.Once
	closeErr  error

	writeMu sync.Mutex
	readBuf []byte
}

func newWSStream(ws *websocket.Conn, maxFrameBytes int, secrets []string) *wsStream {
	ctx, cancel := context.WithCancel(context.Background())
	return &wsStream{
		ws:            ws,
		maxFrameBytes: maxFrameBytes,
		secrets:       secrets,
		ctx:           ctx,
		cancel:        cancel,
	}
}

func (s *wsStream) Read(p []byte) (int, error) {
	if len(s.readBuf) > 0 {
		n := copy(p, s.readBuf)
		s.readBuf = s.readBuf[n:]
		if len(s.readBuf) == 0 {
			s.readBuf = nil
		}
		return n, nil
	}

	msgType, data, err := s.ws.Read(s.ctx)
	if err != nil {
		if errors.Is(err, websocket.ErrMessageTooBig) {
			return 0, fmt.Errorf("%w: %s", ErrFrameTooLarge, redactSecretsErr(err, s.secrets).Error())
		}
		return 0, redactSecretsErr(err, s.secrets)
	}
	if msgType != websocket.MessageText {
		return 0, ErrInvalidJSON
	}
	if len(data) > s.maxFrameBytes {
		return 0, ErrFrameTooLarge
	}
	if bytes.ContainsAny(data, "\r\n") {
		var compact bytes.Buffer
		if err := json.Compact(&compact, data); err != nil {
			return 0, ErrInvalidJSON
		}
		data = compact.Bytes()
	}

	frame := make([]byte, len(data)+1)
	copy(frame, data)
	frame[len(data)] = '\n'

	n := copy(p, frame)
	if n < len(frame) {
		s.readBuf = frame[n:]
	}
	return n, nil
}

func (s *wsStream) Write(p []byte) (int, error) {
	payload := bytes.TrimSuffix(p, []byte{'\n'})
	payload = bytes.TrimSuffix(payload, []byte{'\r'})
	if len(payload) > s.maxFrameBytes {
		return 0, ErrFrameTooLarge
	}

	s.writeMu.Lock()
	err := s.ws.Write(s.ctx, websocket.MessageText, payload)
	s.writeMu.Unlock()
	if err != nil {
		return 0, redactSecretsErr(err, s.secrets)
	}
	return len(p), nil
}

func (s *wsStream) Close() error {
	s.closeOnce.Do(func() {
		s.cancel()
		s.closeErr = redactSecretsErr(s.ws.CloseNow(), s.secrets)
	})
	return s.closeErr
}
