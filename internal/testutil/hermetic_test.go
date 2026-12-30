package testutil_test

import (
	"os"
	"strings"
	"testing"

	"github.com/xiaolai/ianus-go/internal/testutil"
)

func TestHermeticEnvIsolatesAndScrubsSecrets(t *testing.T) {
	realHome := os.Getenv("HOME")
	t.Setenv("OPENAI_API_KEY", "sk-should-never-leak-1234567890")
	t.Setenv("HTTPS_PROXY", "http://127.0.0.1:9999")
	t.Setenv("SSH_AUTH_SOCK", "/tmp/fake-ssh.sock")

	env := testutil.HermeticEnv(t)
	if env.Home == realHome {
		t.Fatalf("hermetic Home equals real HOME %q", realHome)
	}
	if got := os.Getenv("HOME"); got != realHome {
		t.Fatalf("HermeticEnv mutated parent HOME: got %q, want %q", got, realHome)
	}

	child := env.ChildEnv("IANUS_CUSTOM=1")
	kv := make(map[string]string, len(child))
	for _, entry := range child {
		k, v, ok := strings.Cut(entry, "=")
		if ok {
			kv[k] = v
		}
	}
	if kv["HOME"] != env.Home {
		t.Fatalf("child HOME=%q, want %q", kv["HOME"], env.Home)
	}
	if kv["IANUS_CUSTOM"] != "1" {
		t.Fatalf("missing extra env var IANUS_CUSTOM")
	}
	for _, forbidden := range testutil.ForbiddenEnvKeys {
		if _, exists := kv[forbidden]; exists {
			t.Fatalf("forbidden env key leaked into ChildEnv: %s", forbidden)
		}
	}
}
