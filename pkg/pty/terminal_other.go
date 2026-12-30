//go:build !unix

package pty

import "context"

// Terminal is unsupported on non-Unix platforms and fails closed.
type Terminal struct{}

// Open fails closed with ErrUnsupportedPlatform on non-Unix platforms.
func Open(context.Context, Options) (*Terminal, error) {
	return nil, ErrUnsupportedPlatform
}

// Read fails closed with ErrUnsupportedPlatform on non-Unix platforms.
func (t *Terminal) Read([]byte) (int, error) {
	return 0, ErrUnsupportedPlatform
}

// Write fails closed with ErrUnsupportedPlatform on non-Unix platforms.
func (t *Terminal) Write([]byte) (int, error) {
	return 0, ErrUnsupportedPlatform
}

// Resize fails closed with ErrUnsupportedPlatform on non-Unix platforms.
func (t *Terminal) Resize(uint16, uint16) error {
	return ErrUnsupportedPlatform
}

// Size fails closed with ErrUnsupportedPlatform on non-Unix platforms.
func (t *Terminal) Size() (uint16, uint16, error) {
	return 0, 0, ErrUnsupportedPlatform
}

// Wait fails closed with ErrUnsupportedPlatform on non-Unix platforms.
func (t *Terminal) Wait() (int, error) {
	return -1, ErrUnsupportedPlatform
}

// Close is a no-op on non-Unix platforms.
func (t *Terminal) Close() error { return nil }

// Run fails closed with ErrUnsupportedPlatform on non-Unix platforms.
func Run(context.Context, Options) (int, error) {
	return -1, ErrUnsupportedPlatform
}

// LoginInteractive fails closed with ErrUnsupportedPlatform on non-Unix platforms.
func LoginInteractive(context.Context, LoginRequest) (LoginResult, error) {
	return LoginResult{ExitCode: -1}, ErrUnsupportedPlatform
}
