// Package codexapp implements the Codex app-server stdio dialect (codex 0.180.0).
// Codex omits "jsonrpc":"2.0" on outbound frames and returns -32600 for unknown methods.
package codexapp

import (
	"context"
	"errors"
	"io"

	"github.com/xiaolai/ianus-go/pkg/dialect"
)

const (
	defaultBinary   = "codex"
	protocolVersion = "codex-app-server/v1"
)

// Dialect implements dialect.Dialect for codex app-server.
type Dialect struct{}

// New returns a Codex app-server dialect instance.
func New() *Dialect {
	return &Dialect{}
}

// ID returns DialectCodexApp.
func (*Dialect) ID() dialect.DialectID { return dialect.DialectCodexApp }

// Provider returns ProviderCodex.
func (*Dialect) Provider() dialect.Provider { return dialect.ProviderCodex }

// ProtocolVersion returns the codex app-server protocol version label.
func (*Dialect) ProtocolVersion() string { return protocolVersion }

// Capabilities returns the feature set supported by codex app-server.
func (*Dialect) Capabilities() dialect.Capabilities {
	return dialect.Capabilities{
		Resume:    true,
		Fork:      true,
		Approvals: true,
		Interrupt: true,
		Streaming: true,
		Usage:     true,
	}
}

// BuildLaunchPlan constructs the stdio launch plan for codex app-server.
func (*Dialect) BuildLaunchPlan(profile dialect.Profile, opts dialect.LaunchOptions) (dialect.LaunchPlan, error) {
	args := make([]string, 0, 3+len(opts.ExtraFlags))
	args = append(args, "app-server", "--listen", "stdio://")
	args = append(args, opts.ExtraFlags...)
	return dialect.LaunchPlan{
		Binary: dialect.ResolveBinary(opts.BinaryPath, defaultBinary),
		Args:   args,
		Env:    dialect.CopyEnv(profile.Env),
		Dir:    opts.CWD,
	}, nil
}

// Attach binds a Client to tr using rpc.Conn in AllowOmittedVersion mode.
func (*Dialect) Attach(_ context.Context, tr dialect.Transport, cb dialect.Callbacks, opts dialect.AttachOptions) (dialect.SessionClient, error) {
	if tr.ReadCloser == nil || tr.WriteCloser == nil {
		return nil, errors.New("codexapp: transport read/write streams must be non-nil")
	}
	return newClient(tr, cb, opts), nil
}

type transportRWC struct {
	r io.ReadCloser
	w io.WriteCloser
}

func (t transportRWC) Read(p []byte) (int, error)  { return t.r.Read(p) }
func (t transportRWC) Write(p []byte) (int, error) { return t.w.Write(p) }

func (t transportRWC) Close() error {
	rErr := t.r.Close()
	if t.w == nil {
		return rErr
	}
	wErr := t.w.Close()
	return errors.Join(rErr, wErr)
}
