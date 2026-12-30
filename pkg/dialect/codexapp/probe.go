package codexapp

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/xiaolai/ianus-go/pkg/dialect"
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
