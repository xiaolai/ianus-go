// Package runtime exposes the public headless Go SDK surface for ianus-go.
package runtime

import (
	"github.com/xiaolai/ianus-go/pkg/rpc"
	"github.com/xiaolai/ianus-go/pkg/state"
)

// Version identifies the current ianus-go runtime development version.
const Version = "0.0.1-dev"

// Config configures the ianus-go runtime.
type Config struct {
	MaxFrameBytes int
	MaxJSONDepth  int
	Clock         state.Clock
}

// DefaultConfig returns safe default runtime settings.
func DefaultConfig() Config {
	return Config{
		MaxFrameBytes: rpc.DefaultMaxFrameBytes,
		MaxJSONDepth:  rpc.DefaultMaxJSONDepth,
	}
}
