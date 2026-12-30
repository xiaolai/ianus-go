package runtime

import (
	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/dialect"
)

// DefaultWireSpecs returns the golden handshake expectations matching
// tests/conformance/testdata/wire/*.json.
func DefaultWireSpecs() []WireSpec {
	return []WireSpec{
		{
			Target:          "codexapp",
			Provider:        account.ProviderCodex,
			Dialect:         dialect.DialectCodexApp,
			Binary:          "codex",
			VersionArgs:     []string{"--version"},
			ExpectedVersion: "0.180.0",
			RequiredFields: []string{
				"id",
				"result.userAgent",
				"result.codexHome",
				"result.platformFamily",
				"result.platformOs",
			},
		},
		{
			Target:          "acp-agy",
			Provider:        account.ProviderAgy,
			Dialect:         dialect.DialectACP,
			Binary:          "agy",
			VersionArgs:     []string{"--version"},
			ExpectedVersion: "1.6.5",
			RequiredFields: []string{
				"jsonrpc",
				"id",
				"result.protocolVersion",
				"result.agentCapabilities",
				"result.agentInfo.name",
				"result.agentInfo.version",
				"result.authMethods",
			},
			ExpectedValues: map[string]string{
				"jsonrpc":                "2.0",
				"result.protocolVersion": "1",
			},
		},
		{
			Target:          "acp-grok",
			Provider:        account.ProviderGrok,
			Dialect:         dialect.DialectACP,
			Binary:          "grok",
			VersionArgs:     []string{"--version"},
			ExpectedVersion: "2.0.31",
			RequiredFields: []string{
				"jsonrpc",
				"id",
				"result.protocolVersion",
				"result.agentCapabilities",
				"result.authMethods",
				"result._meta.agentVersion",
			},
			ExpectedValues: map[string]string{
				"jsonrpc":                "2.0",
				"result.protocolVersion": "1",
			},
		},
		{
			Target:          "acp-gemini",
			Provider:        account.ProviderGemini,
			Dialect:         dialect.DialectACP,
			Binary:          "gemini",
			VersionArgs:     []string{"--version"},
			ExpectedVersion: "0.1.0",
			RequiredFields: []string{
				"jsonrpc",
				"id",
				"result.protocolVersion",
				"result.agentCapabilities",
				"result.agentInfo.name",
				"result.agentInfo.version",
			},
			ExpectedValues: map[string]string{
				"jsonrpc":                "2.0",
				"result.protocolVersion": "1",
			},
		},
		{
			Target:          "claudestream",
			Provider:        account.ProviderClaude,
			Dialect:         dialect.DialectClaudeStream,
			Binary:          "claude",
			VersionArgs:     []string{"--version"},
			ExpectedVersion: "2.1.358",
			RequiredFields: []string{
				"type",
				"subtype",
				"session_id",
				"tools",
				"model",
				"permissionMode",
				"claude_code_version",
			},
			ExpectedValues: map[string]string{
				"type":    "system",
				"subtype": "init",
			},
		},
		{
			Target:          "claude-acp",
			Provider:        account.ProviderClaude,
			Dialect:         dialect.DialectClaudeACP,
			Binary:          "claude-agent-acp",
			VersionArgs:     []string{"--version"},
			ExpectedVersion: "0.1.0",
			RequiredFields: []string{
				"jsonrpc",
				"id",
				"result.protocolVersion",
				"result.agentCapabilities",
				"result.agentInfo.name",
				"result.agentInfo.version",
			},
			ExpectedValues: map[string]string{
				"jsonrpc":                "2.0",
				"result.protocolVersion": "1",
			},
		},
	}
}
