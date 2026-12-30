package acp

import (
	"fmt"
	"strings"

	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/state"
)

// NewClaudeACPDialect returns an opt-in official Claude ACP dialect
// ("claude-acp-v1") that reuses the shared ACP v1 client and framing.
func NewClaudeACPDialect() *Dialect {
	return &Dialect{
		provider:  dialect.ProviderClaude,
		dialectID: dialect.DialectClaudeACP,
	}
}

func buildClaudeACPLaunchPlan(profile dialect.Profile, opts dialect.LaunchOptions) (dialect.LaunchPlan, error) {
	bin := dialect.ResolveBinary(opts.BinaryPath, "claude-agent-acp")
	env := dialect.CopyEnv(profile.Env)
	if profile.Mode == state.IsolationIsolated {
		hasConfigDir := envHasNonEmpty(env, "CLAUDE_CONFIG_DIR") || strings.TrimSpace(profile.VendorHome) != ""
		hasHome := envHasNonEmpty(env, "HOME") || strings.TrimSpace(profile.HomeDir) != ""
		if !hasConfigDir || !hasHome {
			return dialect.LaunchPlan{}, fmt.Errorf("%w: claude-acp isolated mode requires both CLAUDE_CONFIG_DIR and HOME", dialect.ErrInvalidLaunchConfig)
		}
		if !envHasNonEmpty(env, "CLAUDE_CONFIG_DIR") && strings.TrimSpace(profile.VendorHome) != "" {
			env = append(env, "CLAUDE_CONFIG_DIR="+profile.VendorHome)
		}
		if !envHasNonEmpty(env, "HOME") && strings.TrimSpace(profile.HomeDir) != "" {
			env = append(env, "HOME="+profile.HomeDir)
		}
		env = preserveMiseEnvIfShim(bin, env)
	}
	args := append([]string(nil), opts.ExtraFlags...)
	return dialect.LaunchPlan{
		Binary: bin,
		Args:   args,
		Env:    env,
		Dir:    opts.CWD,
	}, nil
}
