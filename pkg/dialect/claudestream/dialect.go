// Package claudestream implements the non-JSON-RPC stream-json v1 NDJSON
// dialect for Claude Code (claude 2.1.358). It uses pkg/rpc.Framer directly
// with a serialized JSON line writer, never pkg/rpc.Conn.
package claudestream

import (
	"context"
	"errors"

	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/state"
)

const (
	defaultBinary   = "claude"
	protocolVersion = "stream-json-v1"
)

// Dialect implements dialect.Dialect for Claude Code stream-json v1.
type Dialect struct{}

// New returns a Claude stream-json v1 dialect instance.
func New() *Dialect {
	return &Dialect{}
}

// ID returns DialectClaudeStream.
func (*Dialect) ID() dialect.DialectID { return dialect.DialectClaudeStream }

// Provider returns ProviderClaude.
func (*Dialect) Provider() dialect.Provider { return dialect.ProviderClaude }

// ProtocolVersion returns the stream-json protocol version label.
func (*Dialect) ProtocolVersion() string { return protocolVersion }

// Capabilities returns the feature set supported by claudestream-v1.
func (*Dialect) Capabilities() dialect.Capabilities {
	return dialect.Capabilities{
		Resume:    false,
		Fork:      false,
		Approvals: true,
		Interrupt: true,
		Streaming: true,
		Usage:     true,
	}
}

// BuildLaunchPlan constructs the stdio launch plan for Claude Code stream-json.
// In isolated mode, --bare and --no-session-persistence are enabled by default
// to avoid /tmp/cc-socks/<pid>.sock and Keychain reads.
func (*Dialect) BuildLaunchPlan(profile dialect.Profile, opts dialect.LaunchOptions) (dialect.LaunchPlan, error) {
	args := []string{
		"--print",
		"--input-format", "stream-json",
		"--output-format", "stream-json",
		"--verbose",
		"--permission-prompt-tool", "stdio",
	}
	if opts.NoPersistence || profile.Mode == state.IsolationIsolated {
		args = append(args, "--no-session-persistence")
	}
	if opts.ClaudeBare || profile.Mode == state.IsolationIsolated {
		args = append(args, "--bare")
	}
	if opts.Model != "" {
		args = append(args, "--model", opts.Model)
	}
	args = append(args, opts.ExtraFlags...)
	return dialect.LaunchPlan{
		Binary: dialect.ResolveBinary(opts.BinaryPath, defaultBinary),
		Args:   args,
		Env:    dialect.CopyEnv(profile.Env),
		Dir:    opts.CWD,
	}, nil
}

// Attach binds a Client to tr using pkg/rpc.Framer directly.
func (*Dialect) Attach(_ context.Context, tr dialect.Transport, cb dialect.Callbacks, opts dialect.AttachOptions) (dialect.SessionClient, error) {
	if tr.ReadCloser == nil || tr.WriteCloser == nil {
		return nil, errors.New("claudestream: transport read/write streams must be non-nil")
	}
	return newClient(tr, cb, opts), nil //nolint:contextcheck // Attach ctx scopes attach only; client lifetime ends at Close.
}
