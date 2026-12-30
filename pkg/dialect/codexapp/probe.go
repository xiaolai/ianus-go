package codexapp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/rpc"
)

const maxModelListPages = 20

// ProbeResult holds raw read-only JSON-RPC responses from a warm codex app-server.
type ProbeResult struct {
	AccountRaw    json.RawMessage
	RateLimitsRaw json.RawMessage
	ModelsRaw     json.RawMessage // merged pages JSON object {"data":[...]} when includeModels is true
}

type modelListParams struct {
	Cursor string `json:"cursor,omitempty"`
}

// Probe performs a strictly read-only warm quota/account/model probe against the
// attached codex app-server connection.
func (c *Client) Probe(ctx context.Context, includeModels bool) (ProbeResult, error) {
	if err := c.checkClosed(); err != nil {
		return ProbeResult{}, err
	}

	var acctRaw json.RawMessage
	if err := c.conn.Call(ctx, "account/read", accountReadParams{RefreshToken: false}, &acctRaw); err != nil {
		return ProbeResult{}, c.wrapCallError("account/read", err)
	}

	res := ProbeResult{
		AccountRaw: dialect.CloneRaw(acctRaw),
	}

	var acctEnv struct {
		Account *struct {
			Type string `json:"type"`
		} `json:"account"`
	}
	if err := json.Unmarshal(acctRaw, &acctEnv); err == nil && acctEnv.Account != nil && acctEnv.Account.Type == "chatgpt" {
		var rlRaw json.RawMessage
		if err := c.conn.Call(ctx, "account/rateLimits/read", struct{}{}, &rlRaw); err != nil {
			return ProbeResult{}, c.wrapCallError("account/rateLimits/read", err)
		}
		res.RateLimitsRaw = dialect.CloneRaw(rlRaw)
	}

	if includeModels {
		modelsRaw, err := c.probeModels(ctx)
		if err != nil {
			return ProbeResult{}, err
		}
		res.ModelsRaw = modelsRaw
	}

	return res, nil
}

func (c *Client) probeModels(ctx context.Context) (json.RawMessage, error) {
	allModels := make([]json.RawMessage, 0)
	seenCursors := make(map[string]struct{})
	cursor := ""

	for range maxModelListPages {
		var pageResp struct {
			Data       []json.RawMessage `json:"data"`
			Models     []json.RawMessage `json:"models"`
			NextCursor *string           `json:"nextCursor"`
		}
		if err := c.conn.Call(ctx, "model/list", modelListParams{Cursor: cursor}, &pageResp); err != nil {
			return nil, c.wrapCallError("model/list", err)
		}
		if len(pageResp.Data) > 0 {
			allModels = append(allModels, pageResp.Data...)
		} else if len(pageResp.Models) > 0 {
			allModels = append(allModels, pageResp.Models...)
		}
		if pageResp.NextCursor == nil || *pageResp.NextCursor == "" {
			break
		}
		if _, dup := seenCursors[*pageResp.NextCursor]; dup {
			break
		}
		seenCursors[*pageResp.NextCursor] = struct{}{}
		cursor = *pageResp.NextCursor
	}

	encoded, err := json.Marshal(struct {
		Data []json.RawMessage `json:"data"`
	}{Data: allModels})
	if err != nil {
		return nil, fmt.Errorf("codexapp marshal models: %w", err)
	}
	return encoded, nil
}

func (c *Client) checkClosed() error {
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return dialect.ErrClientClosed
	}
	select {
	case <-c.doneCh:
		return dialect.ErrClientClosed
	default:
		return nil
	}
}

const maxTrackedAccountReadIDs = 256

type accountFrameScrubber struct {
	pending        atomic.Int32
	mu             sync.Mutex
	accountReadIDs map[string]struct{}
}

func (s *accountFrameScrubber) scrub(dir rpc.Direction, raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 {
		return raw
	}
	if dir == rpc.ClientToServer {
		if !bytes.Contains(raw, []byte("account/read")) {
			return raw
		}
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		if json.Unmarshal(raw, &req) == nil && req.Method == "account/read" {
			if id := canonicalFrameID(req.ID); id != "" {
				s.mu.Lock()
				if s.accountReadIDs == nil {
					s.accountReadIDs = make(map[string]struct{})
				}
				if len(s.accountReadIDs) >= maxTrackedAccountReadIDs {
					clear(s.accountReadIDs)
					s.pending.Store(0)
				}
				if _, exists := s.accountReadIDs[id]; !exists {
					s.accountReadIDs[id] = struct{}{}
					s.pending.Add(1)
				}
				s.mu.Unlock()
			}
		}
		return raw
	}

	hasPending := s.pending.Load() > 0
	if !hasPending &&
		!containsASCIIFold(raw, "email") &&
		!bytes.Contains(raw, []byte("account/")) &&
		!bytes.Contains(raw, []byte(`"account"`)) {
		return raw
	}

	var idEnv struct {
		ID json.RawMessage `json:"id"`
	}
	var isAccountReadResp bool
	if hasPending && json.Unmarshal(raw, &idEnv) == nil {
		if id := canonicalFrameID(idEnv.ID); id != "" {
			s.mu.Lock()
			if _, ok := s.accountReadIDs[id]; ok {
				delete(s.accountReadIDs, id)
				s.pending.Add(-1)
				isAccountReadResp = true
			}
			s.mu.Unlock()
		}
	}

	dec := json.NewDecoder(bytes.NewReader(bytes.TrimSpace(raw)))
	dec.UseNumber()
	var env map[string]any
	if err := dec.Decode(&env); err != nil {
		return raw
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return raw
	}

	changed := false
	method, _ := env["method"].(string)
	switch {
	case isAccountReadResp:
		if res, ok := env["result"]; ok && redactEmailFields(res) {
			changed = true
		}
		if errObj, ok := env["error"]; ok && redactEmailFields(errObj) {
			changed = true
		}
	case method == "account/updated" || method == "account/login/completed" || method == "account/rateLimits/updated":
		if params, ok := env["params"]; ok && redactEmailFields(params) {
			changed = true
		}
	default:
		// Guard against ServerToClient OnFrame winning the race against ClientToServer OnFrame.
		if resMap, ok := env["result"].(map[string]any); ok {
			if acct, ok := resMap["account"].(map[string]any); ok && redactEmailFields(acct) {
				changed = true
			}
			if redactTopLevelEmail(resMap) {
				changed = true
			}
		}
	}
	if !changed {
		return raw
	}

	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(env); err != nil {
		return raw
	}
	return json.RawMessage(bytes.TrimSuffix(buf.Bytes(), []byte("\n")))
}

func canonicalFrameID(id json.RawMessage) string {
	trimmed := bytes.TrimSpace(id)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	return string(trimmed)
}

func redactTopLevelEmail(m map[string]any) bool {
	changed := false
	for k, v := range m {
		if !strings.EqualFold(k, "email") {
			continue
		}
		if s, ok := v.(string); ok && s != "" && s != activity.RedactedPlaceholder {
			m[k] = activity.RedactedPlaceholder
			changed = true
		}
	}
	return changed
}

func redactEmailFields(v any) bool {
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
			if redactEmailFields(elem) {
				changed = true
			}
		}
	case []any:
		for _, elem := range x {
			if redactEmailFields(elem) {
				changed = true
			}
		}
	}
	return changed
}

func containsASCIIFold(b []byte, needle string) bool {
	if len(needle) == 0 || len(b) < len(needle) {
		return false
	}
	for i := 0; i <= len(b)-len(needle); i++ {
		match := true
		for j := range len(needle) {
			c := b[i+j]
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
			if c != needle[j] {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}
