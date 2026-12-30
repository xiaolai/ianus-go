package cliproxy

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// Client is a stateless HTTP/SSE client for CLIProxyAPI or OpenAI-compatible
// inference endpoints.
type Client struct {
	baseURL          string
	apiKey           string
	accountID        string
	accountHeader    string
	httpClient       *http.Client
	maxResponseBytes int64
	maxErrorBytes    int64
	maxSSEEventBytes int
	redactor         *errorRedactor
}

// NewClient constructs a validated stateless inference client.
func NewClient(cfg Config) (*Client, error) {
	base, err := normalizeBaseURL(cfg.BaseURL)
	if err != nil {
		return nil, err
	}
	hdr := strings.TrimSpace(cfg.AccountHeader)
	if hdr == "" {
		hdr = defaultAccountHeader
	}
	maxResp := cfg.MaxResponseBytes
	if maxResp <= 0 {
		maxResp = defaultMaxResponseBytes
	}
	maxErr := cfg.MaxErrorBytes
	if maxErr <= 0 {
		maxErr = defaultMaxErrorBytes
	}
	maxSSE := cfg.MaxSSEEventBytes
	if maxSSE <= 0 {
		maxSSE = defaultMaxSSEEventBytes
	}

	var hc *http.Client
	if cfg.HTTPClient != nil {
		clone := *cfg.HTTPClient
		clone.CheckRedirect = refuseRedirect
		hc = &clone
	} else {
		hc = &http.Client{
			Timeout:       defaultHTTPTimeout,
			CheckRedirect: refuseRedirect,
		}
	}

	literals := make([]string, 0, len(cfg.Secrets)+1)
	if cfg.APIKey != "" {
		literals = append(literals, cfg.APIKey)
	}
	literals = append(literals, cfg.Secrets...)

	return &Client{
		baseURL:          base,
		apiKey:           cfg.APIKey,
		accountID:        strings.TrimSpace(cfg.AccountID),
		accountHeader:    hdr,
		httpClient:       hc,
		maxResponseBytes: maxResp,
		maxErrorBytes:    maxErr,
		maxSSEEventBytes: maxSSE,
		redactor:         newErrorRedactor(literals...),
	}, nil
}

func refuseRedirect(*http.Request, []*http.Request) error {
	return http.ErrUseLastResponse
}

func normalizeBaseURL(raw string) (string, error) {
	trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
	if trimmed == "" {
		return "", fmt.Errorf("%w: BaseURL is required", ErrInvalidConfig)
	}
	u, err := url.Parse(trimmed)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return "", fmt.Errorf("%w: invalid BaseURL %q", ErrInvalidConfig, raw)
	}
	return trimmed, nil
}

func (c *Client) endpoint(path string) string {
	if strings.HasSuffix(c.baseURL, "/v1") && strings.HasPrefix(path, "/v1/") {
		return c.baseURL + strings.TrimPrefix(path, "/v1")
	}
	return c.baseURL + path
}

func (c *Client) newRequest(ctx context.Context, method, path, accept, accountID string, body any) (*http.Request, error) {
	var bodyReader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("cliproxy: encode request: %w", err)
		}
		bodyReader = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.endpoint(path), bodyReader)
	if err != nil {
		return nil, fmt.Errorf("cliproxy: build request: %w", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if accept != "" {
		req.Header.Set("Accept", accept)
	}
	if c.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
	}
	acct := strings.TrimSpace(accountID)
	if acct == "" {
		acct = c.accountID
	}
	if acct != "" {
		req.Header.Set(c.accountHeader, acct)
	}
	return req, nil
}

func (c *Client) readErrorResponse(resp *http.Response) error {
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, c.maxErrorBytes))
	summary := c.redactor.sanitizeErrorBody(raw, resp.Header.Get("Content-Type"))
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		if summary == "" {
			summary = "redirect blocked"
		}
		return &APIError{
			StatusCode: resp.StatusCode,
			Summary:    summary,
			Err:        ErrRedirectRefused,
		}
	}
	return &APIError{
		StatusCode: resp.StatusCode,
		Summary:    summary,
	}
}

func (c *Client) readBoundedJSON(resp *http.Response, dst any) error {
	limited := io.LimitReader(resp.Body, c.maxResponseBytes+1)
	raw, err := io.ReadAll(limited)
	if err != nil {
		return fmt.Errorf("cliproxy: read response: %w", err)
	}
	if int64(len(raw)) > c.maxResponseBytes {
		return ErrResponseTooLarge
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return fmt.Errorf("cliproxy: decode response: %w", err)
	}
	return nil
}

func validateCompletionReq(req CompletionRequest) error {
	if strings.TrimSpace(req.Model) == "" {
		return fmt.Errorf("%w: model is required", ErrInvalidRequest)
	}
	if len(req.Messages) == 0 {
		return fmt.Errorf("%w: messages are required", ErrInvalidRequest)
	}
	return nil
}

// Complete sends a non-streaming chat completion request and decodes the response.
func (c *Client) Complete(ctx context.Context, req CompletionRequest) (Response, error) {
	if err := validateCompletionReq(req); err != nil {
		return Response{}, err
	}
	req.Stream = false
	httpReq, err := c.newRequest(ctx, http.MethodPost, "/v1/chat/completions", "application/json", req.AccountID, req)
	if err != nil {
		return Response{}, err
	}
	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return Response{}, fmt.Errorf("cliproxy: request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return Response{}, c.readErrorResponse(resp)
	}
	var out Response
	if err := c.readBoundedJSON(resp, &out); err != nil {
		return Response{}, err
	}
	return out, nil
}

// ListModels queries /v1/models and returns the configured model list.
func (c *Client) ListModels(ctx context.Context) ([]Model, error) {
	httpReq, err := c.newRequest(ctx, http.MethodGet, "/v1/models", "application/json", "", nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("cliproxy: list models failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, c.readErrorResponse(resp)
	}
	var list modelListResponse
	if err := c.readBoundedJSON(resp, &list); err != nil {
		return nil, err
	}
	return list.Data, nil
}

// Stream opens a streaming chat completion request and emits bounded SSE events
// until [DONE], EOF, error, or ctx cancellation. The returned channel is always closed.
func (c *Client) Stream(ctx context.Context, req CompletionRequest) (<-chan StreamEvent, error) {
	if err := validateCompletionReq(req); err != nil {
		return nil, err
	}
	req.Stream = true
	httpReq, err := c.newRequest(ctx, http.MethodPost, "/v1/chat/completions", "text/event-stream", req.AccountID, req)
	if err != nil {
		return nil, err
	}
	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("cliproxy: stream request failed: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		apiErr := c.readErrorResponse(resp)
		_ = resp.Body.Close()
		return nil, apiErr
	}

	ch := make(chan StreamEvent, 16)
	go c.consumeSSE(ctx, resp.Body, ch)
	return ch, nil
}

func (c *Client) consumeSSE(ctx context.Context, body io.ReadCloser, ch chan<- StreamEvent) {
	defer close(ch)
	defer func() { _ = body.Close() }()

	scanner := bufio.NewScanner(body)
	bufSize := min(4096, c.maxSSEEventBytes)
	scanner.Buffer(make([]byte, bufSize), c.maxSSEEventBytes)

	var dataBuf bytes.Buffer
	emit := func(ev StreamEvent) bool {
		select {
		case ch <- ev:
			return true
		case <-ctx.Done():
			return false
		}
	}

	flushEvent := func() (cont bool, done bool) {
		if dataBuf.Len() == 0 {
			return true, false
		}
		payload := strings.TrimSpace(dataBuf.String())
		dataBuf.Reset()
		if payload == "" {
			return true, false
		}
		if payload == "[DONE]" {
			emit(StreamEvent{Done: true})
			return false, true
		}
		var errEnv struct {
			Error json.RawMessage `json:"error"`
		}
		if err := json.Unmarshal([]byte(payload), &errEnv); err == nil {
			if rawErr := bytes.TrimSpace(errEnv.Error); len(rawErr) > 0 && string(rawErr) != "null" {
				summary := c.redactor.sanitizeErrorBody([]byte(payload), "application/json")
				emit(StreamEvent{Err: &APIError{
					StatusCode: http.StatusOK,
					Summary:    summary,
				}})
				return false, true
			}
		}
		var ev StreamEvent
		if err := json.Unmarshal([]byte(payload), &ev); err != nil {
			emit(StreamEvent{Err: fmt.Errorf("cliproxy: decode SSE event: %w", err)})
			return false, true
		}
		return emit(ev), false
	}

	for scanner.Scan() {
		if ctx.Err() != nil {
			return
		}
		line := strings.TrimRight(scanner.Text(), "\r")
		if line == "" {
			cont, done := flushEvent()
			if !cont || done {
				return
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		if strings.HasPrefix(line, "data:") {
			val := strings.TrimPrefix(line, "data:")
			val = strings.TrimPrefix(val, " ")
			addLen := len(val)
			if dataBuf.Len() > 0 {
				addLen++ // newline separator
			}
			if dataBuf.Len()+addLen > c.maxSSEEventBytes {
				emit(StreamEvent{Err: ErrEventTooLarge})
				return
			}
			if dataBuf.Len() > 0 {
				dataBuf.WriteByte('\n')
			}
			dataBuf.WriteString(val)
		}
	}

	if err := scanner.Err(); err != nil {
		if ctx.Err() != nil {
			return
		}
		if errors.Is(err, bufio.ErrTooLong) {
			emit(StreamEvent{Err: ErrEventTooLarge})
			return
		}
		emit(StreamEvent{Err: fmt.Errorf("cliproxy: read SSE stream: %w", err)})
		return
	}

	// Flush trailing event if stream ended without a final blank line.
	if dataBuf.Len() > 0 {
		flushEvent()
	}
}
