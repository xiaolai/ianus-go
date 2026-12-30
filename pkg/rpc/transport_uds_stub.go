//go:build !unix

package rpc

import (
	"context"
	"fmt"
)

// DialUnixSocket fails closed on non-Unix platforms.
func DialUnixSocket(_ context.Context, _ string, _ ConnOptions) (*Conn, error) {
	return nil, fmt.Errorf("%w: DialUnixSocket requires unix", ErrUnsupportedPlatform)
}
