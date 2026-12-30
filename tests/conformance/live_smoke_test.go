//go:build live

package conformance_test

import (
	"context"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/internal/testutil"
)

func TestLiveInstalledBinariesReadOnly(t *testing.T) {
	env := testutil.HermeticEnv(t)
	bins := []string{"codex", "agy"}

	for _, name := range bins {
		t.Run(name, func(t *testing.T) {
			binPath, err := exec.LookPath(name)
			if err != nil {
				t.Fatalf("required live binary %q not found on PATH: %v", name, err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			cmd := exec.CommandContext(ctx, binPath, "--version")
			cmd.Env = env.ChildEnv()
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("%s --version failed: %v (output=%q)", binPath, err, strings.TrimSpace(string(out)))
			}
			version := strings.TrimSpace(string(out))
			if version == "" {
				t.Fatalf("%s --version returned empty output", binPath)
			}
			t.Logf("%s: %s", name, version)
		})
	}
}
