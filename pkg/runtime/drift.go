package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/dialect"
)

const (
	defaultWireTimeout = 3 * time.Second
	maxWireOutputBytes = 8 << 10
	maxWireDetailRunes = 240
)

var wireSemverRe = regexp.MustCompile(`\b(\d+\.\d+\.\d+(?:[-+][A-Za-z0-9.-]+)?)\b`)

// DriftStatus classifies the protocol drift check outcome for one wire target.
type DriftStatus string

const (
	DriftOK          DriftStatus = "ok"
	DriftDetected    DriftStatus = "drift"
	DriftUnavailable DriftStatus = "unavailable"
	DriftError       DriftStatus = "error"
)

// WireSpec defines the expected read-only CLI version and golden handshake
// schema for one supported wire target.
type WireSpec struct {
	Target          string
	Provider        account.Provider
	Dialect         dialect.DialectID
	Binary          string
	VersionArgs     []string
	VersionInput    string
	ExpectedVersion string
	RequiredFields  []string
	ExpectedValues  map[string]string
}

// WireDriftEntry reports the observed drift status for one wire target.
type WireDriftEntry struct {
	Target          string      `json:"target"`
	Provider        string      `json:"provider"`
	Dialect         string      `json:"dialect"`
	Binary          string      `json:"binary"`
	BinaryPath      string      `json:"binary_path,omitempty"`
	Status          DriftStatus `json:"status"`
	ExpectedVersion string      `json:"expected_version"`
	ObservedVersion string      `json:"observed_version,omitempty"`
	MissingFields   []string    `json:"missing_fields,omitempty"`
	ChangedFields   []string    `json:"changed_fields,omitempty"`
	Detail          string      `json:"detail,omitempty"`
}

// DriftReport is the structured, strictly read-only output of CheckWire.
type DriftReport struct {
	CheckedAt   time.Time        `json:"checked_at"`
	ReadOnly    bool             `json:"read_only"`
	FixturesDir string           `json:"fixtures_dir,omitempty"`
	Entries     []WireDriftEntry `json:"entries"`
}

// WireCommandRunner executes a bounded, read-only version probe command.
type WireCommandRunner func(ctx context.Context, binary string, args []string) (stdout, stderr string, err error)

// WireCheckOptions configures CheckWire.
type WireCheckOptions struct {
	// Targets optionally restricts the checked target names. Empty checks all DefaultWireSpecs().
	Targets []string
	// FixturesDir optionally loads <FixturesDir>/<target>.json and validates each against its WireSpec.
	FixturesDir string
	// BinaryOverrides maps target name or provider name to an executable path/name override.
	BinaryOverrides map[string]string
	// Timeout bounds each per-provider command check (default 3s).
	Timeout time.Duration
	// Runner overrides command execution for deterministic tests.
	Runner WireCommandRunner
	// ObservedPayloads optionally supplies captured handshake JSON payloads keyed by target name.
	ObservedPayloads map[string]json.RawMessage
	// Clock overrides time.Now().
	Clock func() time.Time
}

// CheckWire inspects installed provider CLI versions (via bounded read-only
// --version invocations) and optionally validates observed or fixture handshake
// payloads against DefaultWireSpecs(). It never creates a database, refreshes
// tokens, mutates disk state, or executes paid model turns.
func CheckWire(ctx context.Context, opts WireCheckOptions) DriftReport {
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = defaultWireTimeout
	}
	now := time.Now().UTC()
	if opts.Clock != nil {
		now = opts.Clock().UTC()
	}

	specs := DefaultWireSpecs()
	if len(opts.Targets) > 0 {
		filtered := make([]WireSpec, 0, len(opts.Targets))
		for _, s := range specs {
			if slices.Contains(opts.Targets, s.Target) {
				filtered = append(filtered, s)
			}
		}
		specs = filtered
	}

	entries := make([]WireDriftEntry, 0, len(specs))
	for _, spec := range specs {
		entries = append(entries, checkOneWireSpec(ctx, spec, opts, timeout, opts.Runner))
	}
	return DriftReport{
		CheckedAt:   now,
		ReadOnly:    true,
		FixturesDir: opts.FixturesDir,
		Entries:     entries,
	}
}

func checkOneWireSpec(
	ctx context.Context,
	spec WireSpec,
	opts WireCheckOptions,
	timeout time.Duration,
	runner WireCommandRunner,
) WireDriftEntry {
	entry := WireDriftEntry{
		Target:          spec.Target,
		Provider:        string(spec.Provider),
		Dialect:         string(spec.Dialect),
		Binary:          spec.Binary,
		ExpectedVersion: spec.ExpectedVersion,
		Status:          DriftOK,
	}
	var notes []string

	// Validate optional observed payload or fixture JSON first.
	payload, payloadErr := loadWirePayload(spec, opts)
	schemaOK := true
	if payloadErr != nil {
		entry.Status = DriftError
		notes = append(notes, activity.SafeDiagnostic(payloadErr.Error(), maxWireDetailRunes))
		schemaOK = false
	} else if len(payload) > 0 {
		missing, changed, vErr := ValidateWirePayload(spec, payload)
		entry.MissingFields = missing
		entry.ChangedFields = changed
		if vErr != nil {
			entry.Status = DriftError
			notes = append(notes, activity.SafeDiagnostic(vErr.Error(), maxWireDetailRunes))
			schemaOK = false
		} else if len(missing) > 0 || len(changed) > 0 {
			entry.Status = DriftDetected
			notes = append(notes, "handshake schema drift")
			schemaOK = false
		}
	}

	binName := spec.Binary
	if opts.BinaryOverrides != nil {
		if ov := strings.TrimSpace(opts.BinaryOverrides[spec.Target]); ov != "" {
			binName = ov
		} else if ov := strings.TrimSpace(opts.BinaryOverrides[string(spec.Provider)]); ov != "" && spec.Target != "claude-acp" {
			binName = ov
		}
	}

	binPath := binName
	if opts.Runner == nil {
		found, err := exec.LookPath(binName)
		if err != nil {
			if schemaOK {
				entry.Status = DriftUnavailable
			}
			notes = append(notes, "binary not found")
			entry.Detail = strings.Join(notes, "; ")
			return entry
		}
		binPath = found
	}
	entry.BinaryPath = binPath

	cmdCtx, cancel := context.WithTimeout(ctx, timeout)
	var stdout, stderr string
	var runErr error
	if runner != nil {
		stdout, stderr, runErr = runner(cmdCtx, binPath, spec.VersionArgs)
	} else {
		stdout, stderr, runErr = defaultWireRunnerWithInput(cmdCtx, binPath, spec.VersionArgs, spec.VersionInput)
	}
	timedOut := errors.Is(cmdCtx.Err(), context.DeadlineExceeded)
	canceled := errors.Is(cmdCtx.Err(), context.Canceled)
	cancel()

	if runErr != nil {
		if entry.Status == DriftOK {
			entry.Status = DriftError
		}
		switch {
		case timedOut:
			notes = append(notes, fmt.Sprintf("version check timed out after %s", timeout))
		case canceled:
			notes = append(notes, "version check canceled")
		default:
			msg := strings.TrimSpace(stderr)
			if msg == "" {
				msg = runErr.Error()
			}
			notes = append(notes, activity.SafeDiagnostic(msg, maxWireDetailRunes))
		}
		entry.Detail = strings.Join(notes, "; ")
		return entry
	}

	observed := extractWireVersion(stdout)
	if observed == "" {
		observed = extractWireVersion(stderr)
	}
	entry.ObservedVersion = observed
	if observed == "" {
		if entry.Status == DriftOK {
			entry.Status = DriftError
		}
		notes = append(notes, "could not parse CLI version")
	} else if observed != spec.ExpectedVersion {
		if entry.Status == DriftOK {
			entry.Status = DriftDetected
		}
		notes = append(notes, fmt.Sprintf("version drift: observed %s, expected %s", observed, spec.ExpectedVersion))
	}

	entry.Detail = strings.Join(notes, "; ")
	return entry
}

func loadWirePayload(spec WireSpec, opts WireCheckOptions) (json.RawMessage, error) {
	if opts.ObservedPayloads != nil {
		if raw, ok := opts.ObservedPayloads[spec.Target]; ok && len(raw) > 0 {
			return raw, nil
		}
	}
	if strings.TrimSpace(opts.FixturesDir) == "" {
		return nil, nil
	}
	fp := filepath.Join(opts.FixturesDir, spec.Target+".json")
	data, err := os.ReadFile(fp) //nolint:gosec // G304: explicit caller-supplied FixturesDir
	if err != nil {
		return nil, fmt.Errorf("read wire fixture %s: %w", spec.Target, err)
	}
	return data, nil
}

// ValidateWirePayload checks required dot-paths and expected scalar values
// against a handshake JSON object.
func ValidateWirePayload(spec WireSpec, raw json.RawMessage) (missing, changed []string, err error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' || !json.Valid(trimmed) {
		return nil, nil, errors.New("wire payload is not a valid JSON object")
	}
	var root map[string]any
	if err := json.Unmarshal(trimmed, &root); err != nil {
		return nil, nil, fmt.Errorf("decode wire payload: %w", err)
	}

	for _, path := range spec.RequiredFields {
		val, ok := lookupDotPath(root, path)
		if !ok || val == nil {
			missing = append(missing, path)
		}
	}
	keys := make([]string, 0, len(spec.ExpectedValues))
	for k := range spec.ExpectedValues {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, path := range keys {
		want := spec.ExpectedValues[path]
		val, ok := lookupDotPath(root, path)
		if !ok || val == nil {
			if !slices.Contains(missing, path) {
				missing = append(missing, path)
			}
			continue
		}
		got, ok := scalarString(val)
		if !ok || got != want {
			changed = append(changed, fmt.Sprintf("%s=%v (want %s)", path, got, want))
		}
	}
	return missing, changed, nil
}

func lookupDotPath(root map[string]any, dotPath string) (any, bool) {
	parts := strings.Split(dotPath, ".")
	var cur any = root
	for _, part := range parts {
		m, ok := cur.(map[string]any)
		if !ok {
			return nil, false
		}
		next, exists := m[part]
		if !exists {
			return nil, false
		}
		cur = next
	}
	return cur, true
}

func scalarString(v any) (string, bool) {
	switch t := v.(type) {
	case string:
		return t, true
	case float64:
		if t == float64(int64(t)) {
			return strconv.FormatInt(int64(t), 10), true
		}
		return strconv.FormatFloat(t, 'f', -1, 64), true
	case bool:
		return strconv.FormatBool(t), true
	default:
		return "", false
	}
}

func extractWireVersion(text string) string {
	trimmed := strings.TrimSpace(text)
	if strings.HasPrefix(trimmed, "{") {
		var env struct {
			Result struct {
				AgentInfo struct {
					Version string `json:"version"`
				} `json:"agentInfo"`
			} `json:"result"`
		}
		if json.Unmarshal([]byte(trimmed), &env) == nil && env.Result.AgentInfo.Version != "" {
			if m := wireSemverRe.FindStringSubmatch(env.Result.AgentInfo.Version); len(m) >= 2 {
				return m[1]
			}
		}
	}
	m := wireSemverRe.FindStringSubmatch(text)
	if len(m) < 2 {
		return ""
	}
	return m[1]
}

type cappedBuffer struct {
	limit int
	buf   bytes.Buffer
}

func (b *cappedBuffer) Write(p []byte) (int, error) {
	rem := b.limit - b.buf.Len()
	if rem > 0 {
		if len(p) > rem {
			b.buf.Write(p[:rem])
		} else {
			b.buf.Write(p)
		}
	}
	return len(p), nil
}

func defaultWireRunnerWithInput(ctx context.Context, binary string, args []string, stdin string) (string, string, error) {
	cmd := exec.CommandContext(ctx, binary, args...) //nolint:gosec // G204: read-only version/initialize probe of fixed or caller-overridden binary
	cmd.Env = account.ScrubNativeEnv(os.Environ())
	if stdin != "" {
		cmd.Stdin = strings.NewReader(stdin)
	}
	cmd.WaitDelay = 500 * time.Millisecond
	stdout := &cappedBuffer{limit: maxWireOutputBytes}
	stderr := &cappedBuffer{limit: maxWireOutputBytes}
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	err := cmd.Run()
	return stdout.buf.String(), stderr.buf.String(), err
}
