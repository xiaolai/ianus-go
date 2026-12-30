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
			ExpectedVersion: "1.6.6",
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
			ExpectedVersion: "0.74.1",
			RequiredFields: []string{
				"jsonrpc",
				"id",
				"result.protocolVersion",
				"result.agentCapabilities",
				"result.agentInfo.name",
				"result.agentInfo.title",
				"result.agentInfo.version",
				"result.authMethods",
			},
			ExpectedValues: map[string]string{
				"jsonrpc":                "2.0",
				"result.protocolVersion": "1",
				"result.agentInfo.name":  "gemini-cli",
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
			VersionInput:    `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{},"clientInfo":{"name":"ianus-wire-check","version":"0.1.0"}}}` + "\n",
			ExpectedVersion: "0.23.1",
			RequiredFields: []string{
				"jsonrpc",
				"id",
				"result.protocolVersion",
				"result.agentCapabilities",
				"result.agentInfo.name",
				"result.agentInfo.title",
				"result.agentInfo.version",
				"result.authMethods",
			},
			ExpectedValues: map[string]string{
				"jsonrpc":                "2.0",
				"result.protocolVersion": "1",
				"result.agentInfo.name":  "@zed-industries/claude-agent-acp",
			},
		},
	}
}
