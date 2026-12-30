// Package pty provides an opt-in interactive PTY fallback side-channel for
// manual vendor login flows. It is strictly isolated from JSON-RPC transports,
// SQLite storage, and structured Activity streams so raw ANSI terminal bytes
// never mix into structured event feeds.
package pty

import (
	"errors"
	"io"
	"time"
)

// Sentinel errors returned by pkg/pty operations.
var (
	ErrUnsupportedPlatform = errors.New("pty: unsupported platform")
	ErrInvalidCommand      = errors.New("pty: binary path is required")
	ErrTerminalClosed      = errors.New("pty: terminal closed")
	ErrUnsupportedStdin    = errors.New("pty: non-file blocking stdin reader is unsupported")
)

// Options configures an opt-in PTY subprocess session.
// Env is never inherited from the parent process: a nil Env starts with an
// empty environment (plus TERM when Term is set).
type Options struct {
	Binary string
	Args   []string
	Env    []string
	Dir    string
	Term   string
	Rows   uint16
	Cols   uint16
	Stdin  io.Reader
	Stdout io.Writer
}

// LoginRequest configures an interactive vendor login command executed over a
// dedicated PTY side-channel.
type LoginRequest struct {
	Binary string
	Args   []string
	Env    []string
	Dir    string
	Term   string
	Rows   uint16
	Cols   uint16
	Stdin  io.Reader
	Stdout io.Writer
}

// LoginResult reports the outcome of LoginInteractive.
type LoginResult struct {
	ExitCode  int
	Cancelled bool
	Duration  time.Duration
}
