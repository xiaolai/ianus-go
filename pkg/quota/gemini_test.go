package quota

import (
	"context"
	"errors"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func TestProbeGemini_MissingBinaryFailsClosedUnavailable(t *testing.T) {
	p := NewProber(nil)
	p.GeminiBinary = filepath.Join(t.TempDir(), "nonexistent-gemini-bin")

	for _, mode := range []state.IsolationMode{state.IsolationIsolated, state.IsolationNative} {
		obs := p.Probe(context.Background(), ProbeRequest{
			Account: account.Account{
				AccountID:  "gem-missing",
				Provider:   account.ProviderGemini,
				Mode:       mode,
				ProfileDir: t.TempDir(),
				Generation: 1,
			},
		})
		if obs.Availability != AvailabilityUnavailable {
			t.Fatalf("mode=%v Availability = %q, want AvailabilityUnavailable (err=%q)", mode, obs.Availability, obs.Error)
		}
		if len(obs.Windows) != 0 {
			t.Fatalf("mode=%v expected 0 windows on missing binary, got %+v", mode, obs.Windows)
		}
	}
}

func TestProbeGemini_RunnerEnvAndHonestUnsupported(t *testing.T) {
	profileDir := t.TempDir()
	var gotSpec RunSpec
	p := NewProber(fakeRunner{fn: func(_ context.Context, spec RunSpec) (RunResult, error) {
		gotSpec = spec
		return RunResult{ExitCode: 0, Stdout: []byte("0.1.0\n")}, nil
	}})

	obs := p.Probe(context.Background(), ProbeRequest{
		Account: account.Account{
			AccountID:  "gem-iso",
			Provider:   account.ProviderGemini,
			Mode:       state.IsolationIsolated,
			ProfileDir: profileDir,
			Generation: 2,
		},
	})
	if gotSpec.Binary != "gemini" {
		t.Fatalf("Binary = %q, want gemini", gotSpec.Binary)
	}
	wantHome := filepath.Join(profileDir, "gemini_home")
	if v, ok := envValue(gotSpec.Env, "GEMINI_CLI_HOME"); !ok || v != wantHome {
		t.Fatalf("GEMINI_CLI_HOME = (%q, %v), want %q", v, ok, wantHome)
	}
	if obs.Availability != AvailabilityUnsupported || len(obs.Windows) != 0 {
		t.Fatalf("expected honest AvailabilityUnsupported with zero fake windows, got %+v", obs)
	}

	// Non-zero exit maps to AvailabilityError; ErrNotFound maps to AvailabilityUnavailable.
	pErr := NewProber(fakeRunner{fn: func(context.Context, RunSpec) (RunResult, error) {
		return RunResult{ExitCode: 2, Stderr: []byte("boom")}, nil
	}})
	errObs := pErr.Probe(context.Background(), ProbeRequest{
		Account: account.Account{AccountID: "g-err", Provider: account.ProviderGemini, Mode: state.IsolationNative, Generation: 1},
	})
	if errObs.Availability != AvailabilityError || errObs.Error == "" {
		t.Fatalf("expected AvailabilityError, got %+v", errObs)
	}

	pNF := NewProber(fakeRunner{fn: func(context.Context, RunSpec) (RunResult, error) {
		return RunResult{ExitCode: -1}, exec.ErrNotFound
	}})
	nfObs := pNF.Probe(context.Background(), ProbeRequest{
		Account: account.Account{AccountID: "g-nf", Provider: account.ProviderGemini, Mode: state.IsolationNative, Generation: 1},
	})
	if nfObs.Availability != AvailabilityUnavailable {
		t.Fatalf("expected AvailabilityUnavailable, got %+v", nfObs)
	}
	if DefaultTimeout(account.ProviderGemini) != DefaultGeminiTimeout {
		t.Fatalf("DefaultTimeout(gemini) = %v, want %v", DefaultTimeout(account.ProviderGemini), DefaultGeminiTimeout)
	}
	_ = errors.New("")
}
