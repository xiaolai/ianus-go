package claudestream

import (
	"encoding/json"

	"github.com/xiaolai/ianus-go/pkg/dialect"
)

// InitMetadata captures model, account, capability, and raw response metadata
// returned by the Claude Code initialize control_response.
type InitMetadata struct {
	Models       json.RawMessage `json:"models,omitempty"`
	Account      json.RawMessage `json:"account,omitempty"`
	Capabilities json.RawMessage `json:"capabilities,omitempty"`
	Raw          json.RawMessage `json:"raw,omitempty"`
}

// InitMetadata returns a cloned copy of the initialize control_response
// metadata, or false if Initialize has not captured any metadata.
func (c *Client) InitMetadata() (InitMetadata, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.hasInitMeta {
		return InitMetadata{}, false
	}
	return cloneInitMetadata(c.initMeta), true
}

func extractInitMetadata(raw json.RawMessage) (InitMetadata, bool) {
	if !hasJSONPayload(raw) {
		return InitMetadata{}, false
	}
	var body struct {
		Models       json.RawMessage `json:"models"`
		Account      json.RawMessage `json:"account"`
		Capabilities json.RawMessage `json:"capabilities"`
	}
	_ = json.Unmarshal(raw, &body)
	return InitMetadata{
		Models:       cloneOptionalJSON(body.Models),
		Account:      cloneOptionalJSON(body.Account),
		Capabilities: cloneOptionalJSON(body.Capabilities),
		Raw:          dialect.CloneRaw(raw),
	}, true
}

func cloneOptionalJSON(raw json.RawMessage) json.RawMessage {
	if !hasJSONPayload(raw) {
		return nil
	}
	return dialect.CloneRaw(raw)
}

func cloneInitMetadata(src InitMetadata) InitMetadata {
	return InitMetadata{
		Models:       dialect.CloneRaw(src.Models),
		Account:      dialect.CloneRaw(src.Account),
		Capabilities: dialect.CloneRaw(src.Capabilities),
		Raw:          dialect.CloneRaw(src.Raw),
	}
}
