//go:build !darwin && !linux && !freebsd && !openbsd && !netbsd && !windows

package sync

import (
	"context"
	"fmt"

	"github.com/xiaolai/ianus-go/pkg/account"
)

func acquireSyncLock(_ context.Context, homeRoot string, _ account.Provider, _ string) (func(), error) {
	return nil, fmt.Errorf("%w: %q", ErrUnsupportedPlatform, homeRoot)
}
