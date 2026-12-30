package quota

import (
	"context"
	"strings"
)

type fakeRunner struct {
	fn func(ctx context.Context, spec RunSpec) (RunResult, error)
}

func (f fakeRunner) Run(ctx context.Context, spec RunSpec) (RunResult, error) {
	return f.fn(ctx, spec)
}

func envValue(env []string, key string) (string, bool) {
	prefix := key + "="
	for _, entry := range env {
		if strings.HasPrefix(entry, prefix) {
			return strings.TrimPrefix(entry, prefix), true
		}
	}
	return "", false
}
