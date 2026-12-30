package cliproxy

import (
	"errors"
	"fmt"
	"net/http"
	"time"
)

const (
	defaultAccountHeader    = "X-Account-ID"
	defaultHTTPTimeout      = 60 * time.Second
	defaultMaxResponseBytes = 4 << 20 // 4 MiB
	defaultMaxErrorBytes    = 8192    // 8 KiB
	defaultMaxSSEEventBytes = 1 << 20 // 1 MiB
)

var (
	// ErrInvalidConfig indicates an invalid Client configuration.
	ErrInvalidConfig = errors.New("cliproxy: invalid config")
	// ErrInvalidRequest indicates an invalid inference request.
	ErrInvalidRequest = errors.New("cliproxy: invalid request")
	// ErrRedirectRefused is returned when the server responds with an HTTP 3xx redirect.
	ErrRedirectRefused = errors.New("cliproxy: redirect refused")
	// ErrResponseTooLarge indicates a response exceeded MaxResponseBytes.
	ErrResponseTooLarge = errors.New("cliproxy: response body exceeds limit")
	// ErrEventTooLarge indicates an SSE line or event exceeded MaxSSEEventBytes.
	ErrEventTooLarge = errors.New("cliproxy: SSE event exceeds limit")
)

// Config configures a stateless CLIProxyAPI / OpenAI-compatible HTTP client.
type Config struct {
	BaseURL          string
	APIKey           string
	AccountID        string
	AccountHeader    string
	HTTPClient       *http.Client
	MaxResponseBytes int64
	MaxErrorBytes    int64
	MaxSSEEventBytes int
	Secrets          []string
}

// Message represents a chat completion message or delta.
type Message struct {
	Role    string `json:"role,omitempty"`
	Content string `json:"content,omitempty"`
	Name    string `json:"name,omitempty"`
}

// CompletionRequest is an OpenAI-compatible chat completion request.
type CompletionRequest struct {
	Model       string         `json:"model"`
	Messages    []Message      `json:"messages"`
	MaxTokens   int            `json:"max_tokens,omitempty"`
	Temperature *float64       `json:"temperature,omitempty"`
	AccountID   string         `json:"-"`
	Stream      bool           `json:"stream,omitempty"`
	Metadata    map[string]any `json:"metadata,omitempty"`
}

// Choice represents a single completion choice or streamed delta.
type Choice struct {
	Index        int     `json:"index"`
	Message      Message `json:"message,omitempty"`
	Delta        Message `json:"delta,omitempty"`
	FinishReason string  `json:"finish_reason,omitempty"`
}

// Usage reports token usage returned by the inference server.
type Usage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

// Response is returned by Complete.
type Response struct {
	ID      string   `json:"id"`
	Object  string   `json:"object"`
	Created int64    `json:"created"`
	Model   string   `json:"model"`
	Choices []Choice `json:"choices"`
	Usage   Usage    `json:"usage"`
}

// StreamEvent is emitted on the channel returned by Stream.
type StreamEvent struct {
	ID      string   `json:"id,omitempty"`
	Object  string   `json:"object,omitempty"`
	Created int64    `json:"created,omitempty"`
	Model   string   `json:"model,omitempty"`
	Choices []Choice `json:"choices,omitempty"`
	Usage   *Usage   `json:"usage,omitempty"`
	Done    bool     `json:"-"`
	Err     error    `json:"-"`
}

// Model describes an available model returned by ListModels.
type Model struct {
	ID      string `json:"id"`
	Object  string `json:"object,omitempty"`
	Created int64  `json:"created,omitempty"`
	OwnedBy string `json:"owned_by,omitempty"`
}

type modelListResponse struct {
	Object string  `json:"object"`
	Data   []Model `json:"data"`
}

// APIError represents an HTTP error or refused redirect from the upstream API
// with secrets and oversized HTML bodies scrubbed.
type APIError struct {
	StatusCode int
	Summary    string
	Err        error
}

func (e *APIError) Error() string {
	if e.Summary == "" {
		return fmt.Sprintf("cliproxy: HTTP %d", e.StatusCode)
	}
	return fmt.Sprintf("cliproxy: HTTP %d: %s", e.StatusCode, e.Summary)
}

func (e *APIError) Unwrap() error {
	return e.Err
}
