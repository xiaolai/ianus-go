package proc_test

import (
	"os"
	"testing"

	"go.uber.org/goleak"

	"github.com/xiaolai/ianus-go/internal/testserver"
	"github.com/xiaolai/ianus-go/internal/testutil"
	"github.com/xiaolai/ianus-go/pkg/proc"
)

func TestMain(m *testing.M) {
	if testserver.MaybeRunHelper() {
		return
	}
	goleak.VerifyTestMain(m)
}

func testKey(scope string) proc.ServerKey {
	return proc.ServerKey{
		Dialect:        "acp-v1",
		Provider:       "agy",
		AccountID:      "acct-test",
		IsolationScope: scope,
	}
}

func testServerSpec(t *testing.T, env testutil.Env, scenario testserver.Scenario) proc.LaunchSpec {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("resolve executable: %v", err)
	}
	return proc.LaunchSpec{
		Binary: exe,
		Env: env.ChildEnv(
			testserver.EnvMode+"=1",
			testserver.EnvScenario+"="+string(scenario),
		),
	}
}
