// Package testutil provides hermetic test environment helpers so tests never
// read or mutate the caller's real HOME, XDG dirs, or provider credentials.
package testutil

import (
	"os"
	"path/filepath"
	"testing"
)

// ForbiddenEnvKeys lists parent environment variables scrubbed from child
// processes built by HermeticEnv (defense-in-depth alongside allowlisting).
var ForbiddenEnvKeys = []string{
	"OPENAI_API_KEY",
	"ANTHROPIC_API_KEY",
	"GEMINI_API_KEY",
	"GOOGLE_API_KEY",
	"GOOGLE_GEMINI_BASE_URL",
	"XAI_API_KEY",
	"GROK_API_KEY",
	"CODEX_API_KEY",
	"HTTP_PROXY",
	"HTTPS_PROXY",
	"ALL_PROXY",
	"NO_PROXY",
	"SSH_AUTH_SOCK",
	"LD_PRELOAD",
	"DYLD_INSERT_LIBRARIES",
	"AWS_SECRET_ACCESS_KEY",
	"AWS_ACCESS_KEY_ID",
}

// Env holds isolated temporary directories for a single test.
type Env struct {
	Root       string
	Home       string
	XDGConfig  string
	XDGData    string
	XDGCache   string
	XDGState   string
	TmpDir     string
	pathLookup string
}

// HermeticEnv allocates isolated temp directories under t.TempDir() and
// configures a minimal allowlisted environment for child processes.
func HermeticEnv(t *testing.T) Env {
	t.Helper()
	root := t.TempDir()
	e := Env{
		Root:       root,
		Home:       filepath.Join(root, "home"),
		XDGConfig:  filepath.Join(root, "xdg", "config"),
		XDGData:    filepath.Join(root, "xdg", "data"),
		XDGCache:   filepath.Join(root, "xdg", "cache"),
		XDGState:   filepath.Join(root, "xdg", "state"),
		TmpDir:     filepath.Join(root, "tmp"),
		pathLookup: os.Getenv("PATH"),
	}
	for _, dir := range []string{e.Home, e.XDGConfig, e.XDGData, e.XDGCache, e.XDGState, e.TmpDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatalf("mkdir %s: %v", dir, err)
		}
	}
	return e
}

// ChildEnv returns a minimal allowlisted environment containing zero inherited
// secrets, proxies, or real user directories.
func (e Env) ChildEnv(extra ...string) []string {
	env := []string{
		"HOME=" + e.Home,
		"XDG_CONFIG_HOME=" + e.XDGConfig,
		"XDG_DATA_HOME=" + e.XDGData,
		"XDG_CACHE_HOME=" + e.XDGCache,
		"XDG_STATE_HOME=" + e.XDGState,
		"TMPDIR=" + e.TmpDir,
		"PATH=" + e.pathLookup,
		"LANG=C.UTF-8",
	}
	return append(env, extra...)
}
