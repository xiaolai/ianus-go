package main

import (
	"encoding/json"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xiaolai/ianus-go/pkg/runtime"
)

func TestCLISmoke(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "ianus")
	build := exec.Command("go", "build", "-o", bin, ".") //nolint:gosec // builds test binary from current package
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build failed: %v\n%s", err, out)
	}

	home := t.TempDir()

	// doctor --json
	out, err := exec.Command(bin, "doctor", "--home", home, "--json").CombinedOutput() //nolint:gosec // test binary built above
	if err != nil {
		t.Fatalf("doctor failed: %v\n%s", err, out)
	}
	var doc runtime.DoctorReport
	if err := json.Unmarshal(out, &doc); err != nil {
		t.Fatalf("doctor invalid JSON: %v\n%s", err, out)
	}
	if doc.Version != runtime.Version || doc.HomeDir != home {
		t.Fatalf("unexpected doctor report: %+v", doc)
	}

	// ps --json
	out, err = exec.Command(bin, "ps", "--home", home, "--json").CombinedOutput() //nolint:gosec // test binary built above
	if err != nil {
		t.Fatalf("ps failed: %v\n%s", err, out)
	}
	var ps struct {
		Accounts []any `json:"accounts"`
		Servers  []any `json:"servers"`
	}
	if err := json.Unmarshal(out, &ps); err != nil {
		t.Fatalf("ps invalid JSON: %v\n%s", err, out)
	}

	// replay --json (empty journal succeeds cleanly)
	out, err = exec.Command(bin, "replay", "--home", home, "--json").CombinedOutput() //nolint:gosec // test binary built above
	if err != nil {
		t.Fatalf("replay failed: %v\n%s", err, out)
	}
	if strings.TrimSpace(string(out)) != "" {
		t.Fatalf("expected empty replay output, got %q", out)
	}

	// tail (empty journal exits 0)
	if out, err := exec.Command(bin, "tail", "--home", home).CombinedOutput(); err != nil { //nolint:gosec // test binary built above
		t.Fatalf("tail failed: %v\n%s", err, out)
	}

	// Invalid args and missing turn exit non-zero cleanly.
	for _, args := range [][]string{
		{},
		{"bogus"},
		{"cancel", "--home", home},
		{"cancel", "--home", home, "--turn", "missing"},
		{"run", "--home", home},
		{"replay", "--home", home, "--level", "9"},
	} {
		cmd := exec.Command(bin, args...) //nolint:gosec // test binary built above
		if out, err := cmd.CombinedOutput(); err == nil {
			t.Fatalf("expected non-zero exit for args %v, got output %q", args, out)
		}
	}
}
