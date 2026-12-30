// Package acp implements the ACP v1 JSON-RPC 2.0 stdio dialect shared by
// Antigravity (agy 1.6.5) and Grok (grok 2.0.31).
package acp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"

	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/state"
)

const (
	// MaxUnixSunPathLen enforces macOS sockaddr_un.sun_path safety (104 bytes incl. NUL).
	MaxUnixSunPathLen = 103
	defaultAgyAppData = "antigravity-cli"
	protocolVersion   = "1"
)

// Dialect implements dialect.Dialect for ACP v1 providers (agy and grok).
type Dialect struct {
	provider dialect.Provider
}

// NewAgy returns an ACP v1 dialect configured for Antigravity (agy 1.6.5).
func NewAgy() *Dialect {
	return &Dialect{provider: dialect.ProviderAgy}
}

// NewGrok returns an ACP v1 dialect configured for Grok (grok 2.0.31).
func NewGrok() *Dialect {
	return &Dialect{provider: dialect.ProviderGrok}
}

// ID returns DialectACP.
func (*Dialect) ID() dialect.DialectID { return dialect.DialectACP }

// Provider returns ProviderAgy or ProviderGrok.
func (d *Dialect) Provider() dialect.Provider { return d.provider }

// ProtocolVersion returns the ACP protocol version ("1").
func (*Dialect) ProtocolVersion() string { return protocolVersion }

// Capabilities returns default capabilities for the configured ACP provider.
func (d *Dialect) Capabilities() dialect.Capabilities {
	switch d.provider {
	case dialect.ProviderAgy:
		return dialect.Capabilities{
			Resume:      true,
			Fork:        true,
			Approvals:   true,
			Interrupt:   true,
			Streaming:   true,
			Usage:       true,
			AuthMethods: []string{"oauth-personal", "gemini-api-key", "agent-platform"},
		}
	case dialect.ProviderGrok:
		return dialect.Capabilities{
			Resume:      true,
			Fork:        false,
			Approvals:   true,
			Interrupt:   true,
			Streaming:   true,
			Usage:       true,
			AuthMethods: []string{"grok.com"},
		}
	case dialect.ProviderCodex, dialect.ProviderClaude:
		return dialect.Capabilities{}
	default:
		return dialect.Capabilities{}
	}
}

// BuildLaunchPlan validates provider isolation constraints and builds the stdio command.
func (d *Dialect) BuildLaunchPlan(profile dialect.Profile, opts dialect.LaunchOptions) (dialect.LaunchPlan, error) {
	switch d.provider {
	case dialect.ProviderAgy:
		return buildAgyLaunchPlan(profile, opts)
	case dialect.ProviderGrok:
		return buildGrokLaunchPlan(profile, opts)
	case dialect.ProviderCodex, dialect.ProviderClaude:
		return dialect.LaunchPlan{}, fmt.Errorf("%w: unsupported ACP provider %q", dialect.ErrInvalidLaunchConfig, d.provider)
	default:
		return dialect.LaunchPlan{}, fmt.Errorf("%w: unsupported ACP provider %q", dialect.ErrInvalidLaunchConfig, d.provider)
	}
}

func buildAgyLaunchPlan(profile dialect.Profile, opts dialect.LaunchOptions) (dialect.LaunchPlan, error) {
	args := []string{"acp", "--stdio"}
	if profile.Mode == state.IsolationIsolated {
		appDataRel := profile.AgyAppDataRel
		if appDataRel == "" {
			appDataRel = defaultAgyAppData
		}
		if err := ValidateAgyAppDataRel(appDataRel); err != nil {
			return dialect.LaunchPlan{}, err
		}
		if strings.TrimSpace(profile.VendorHome) == "" {
			return dialect.LaunchPlan{}, fmt.Errorf("%w: agy isolated mode requires VendorHome (--gemini-dir)", dialect.ErrInvalidLaunchConfig)
		}
		args = append(args, "--app-data-dir", appDataRel, "--gemini-dir", profile.VendorHome, "--disable-telemetry")
	} else if profile.AgyAppDataRel != "" {
		if err := ValidateAgyAppDataRel(profile.AgyAppDataRel); err != nil {
			return dialect.LaunchPlan{}, err
		}
	}
	for _, dir := range opts.AdditionalDirs {
		if dir != "" {
			args = append(args, "--add-dir", dir)
		}
	}
	args = append(args, opts.ExtraFlags...)
	return dialect.LaunchPlan{
		Binary: dialect.ResolveBinary(opts.BinaryPath, "agy"),
		Args:   args,
		Env:    dialect.CopyEnv(profile.Env),
		Dir:    opts.CWD,
	}, nil
}

func buildGrokLaunchPlan(profile dialect.Profile, opts dialect.LaunchOptions) (dialect.LaunchPlan, error) {
	args := []string{"agent"}
	if profile.Mode == state.IsolationIsolated {
		hasGrokHome := envHasNonEmpty(profile.Env, "GROK_HOME") || strings.TrimSpace(profile.VendorHome) != ""
		hasHome := envHasNonEmpty(profile.Env, "HOME") || strings.TrimSpace(profile.HomeDir) != ""
		if !hasGrokHome || !hasHome {
			return dialect.LaunchPlan{}, fmt.Errorf("%w: grok isolated mode requires both GROK_HOME and HOME", dialect.ErrInvalidLaunchConfig)
		}
		if profile.GrokLeaderSock == "" {
			return dialect.LaunchPlan{}, fmt.Errorf("%w: grok isolated mode requires GrokLeaderSock", dialect.ErrInvalidLaunchConfig)
		}
		if len(profile.GrokLeaderSock) > MaxUnixSunPathLen {
			return dialect.LaunchPlan{}, fmt.Errorf("%w: grok leader socket exceeds %d bytes (%d)", dialect.ErrInvalidLaunchConfig, MaxUnixSunPathLen, len(profile.GrokLeaderSock))
		}
		args = append(args, "--no-leader", "--leader-socket", profile.GrokLeaderSock)
	} else if profile.GrokLeaderSock != "" {
		if len(profile.GrokLeaderSock) > MaxUnixSunPathLen {
			return dialect.LaunchPlan{}, fmt.Errorf("%w: grok leader socket exceeds %d bytes (%d)", dialect.ErrInvalidLaunchConfig, MaxUnixSunPathLen, len(profile.GrokLeaderSock))
		}
		args = append(args, "--no-leader", "--leader-socket", profile.GrokLeaderSock)
	}
	if opts.Model != "" {
		args = append(args, "-m", opts.Model)
	}
	if opts.ReasoningEffort != "" {
		args = append(args, "--reasoning-effort", opts.ReasoningEffort)
	}
	args = append(args, opts.ExtraFlags...)
	args = append(args, "stdio")
	return dialect.LaunchPlan{
		Binary: dialect.ResolveBinary(opts.BinaryPath, "grok"),
		Args:   args,
		Env:    dialect.CopyEnv(profile.Env),
		Dir:    opts.CWD,
	}, nil
}

// ValidateAgyAppDataRel rejects absolute paths and traversal segments for agy --app-data-dir.
func ValidateAgyAppDataRel(rel string) error {
	if rel == "" {
		return fmt.Errorf("%w: agy --app-data-dir must be non-empty relative name", dialect.ErrInvalidLaunchConfig)
	}
	if filepath.IsAbs(rel) || strings.HasPrefix(rel, "/") || strings.HasPrefix(rel, `\`) {
		return fmt.Errorf("%w: agy --app-data-dir must not be absolute: %q", dialect.ErrInvalidLaunchConfig, rel)
	}
	if strings.Contains(rel, `\`) || strings.Contains(rel, "/") {
		return fmt.Errorf("%w: agy --app-data-dir must be a relative subdirectory name without separators: %q", dialect.ErrInvalidLaunchConfig, rel)
	}
	if rel == "." || rel == ".." {
		return fmt.Errorf("%w: agy --app-data-dir must not be %q", dialect.ErrInvalidLaunchConfig, rel)
	}
	return nil
}

func envHasNonEmpty(env []string, key string) bool {
	prefix := key + "="
	for _, entry := range env {
		if val, ok := strings.CutPrefix(entry, prefix); ok && strings.TrimSpace(val) != "" {
			return true
		}
	}
	return false
}

// Attach binds an ACP Client to tr using rpc.Conn in StrictJSONRPC2 mode.
func (d *Dialect) Attach(_ context.Context, tr dialect.Transport, cb dialect.Callbacks, opts dialect.AttachOptions) (dialect.SessionClient, error) {
	if tr.ReadCloser == nil || tr.WriteCloser == nil {
		return nil, errors.New("acp: transport read/write streams must be non-nil")
	}
	return newClient(d.provider, tr, cb, opts), nil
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
