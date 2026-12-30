package quota

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/state"
)

var (
	agySignedInLineRe = regexp.MustCompile(`(?i)signed\s+in\s+as\s+([^\s()<>]+@[^\s()<>]+)(?:\s*\(([^)]+)\))?`)
)

// ParseAgyUsage parses `agy usage --json` output (command.data.groups[].buckets[]).
// Missing, malformed, boolean, NaN, or out-of-range percentages stay nil (WindowUnknown).
func ParseAgyUsage(raw []byte, lowThresholdBP int64) ([]QuotaWindow, error) {
	var env struct {
		Command struct {
			Data struct {
				Groups []struct {
					Name    json.RawMessage `json:"name"`
					Slug    json.RawMessage `json:"slug"`
					Buckets []struct {
						ID                json.RawMessage `json:"id"`
						Label             json.RawMessage `json:"label"`
						Name              json.RawMessage `json:"name"`
						RemainingPct      json.RawMessage `json:"remaining_pct"`
						RemainingFraction json.RawMessage `json:"remaining_fraction"`
						ResetTime         json.RawMessage `json:"reset_time"`
					} `json:"buckets"`
				} `json:"groups"`
			} `json:"data"`
		} `json:"command"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, fmt.Errorf("quota: decode agy usage: %w", err)
	}
	windows := []QuotaWindow{}
	for _, g := range env.Command.Data.Groups {
		groupName := ""
		if n := StrictString(g.Name); n != nil {
			groupName = *n
		}
		slug := classifyAgyGroupSlug(StrictString(g.Slug), groupName)
		for _, b := range g.Buckets {
			bID := firstNonNilString(b.ID, b.Label, b.Name)
			idPart := "window"
			label := groupName
			if bID != nil {
				idPart = slugifyToken(*bID)
				if label != "" {
					label = label + " " + *bID
				} else {
					label = *bID
				}
			}
			fullID := slug + ":" + idPart
			if label == "" {
				label = fullID
			}
			resetsAt := ParseResetTimeJSON(b.ResetTime)
			remPct := StrictFloat(b.RemainingPct)
			if remPct != nil {
				if _, ok := validPct(remPct); ok {
					windows = append(windows, WindowFromPair(fullID, label, remPct, nil, nil, resetsAt, nil, lowThresholdBP))
					continue
				}
			}
			remFrac := StrictFloat(b.RemainingFraction)
			if remFrac != nil {
				windows = append(windows, WindowFromRemainingFraction(fullID, label, remFrac, nil, resetsAt, nil, lowThresholdBP))
				continue
			}
			windows = append(windows, unknownWindow(fullID, label, nil, resetsAt, nil))
		}
	}
	return windows, nil
}

func classifyAgyGroupSlug(explicit *string, name string) string {
	if explicit != nil {
		if s := slugifyToken(*explicit); s != "" {
			return s
		}
	}
	low := strings.ToLower(strings.TrimSpace(name))
	switch {
	case strings.Contains(low, "gemini"):
		return "gemini"
	case strings.Contains(low, "3p") || strings.Contains(low, "third") || strings.Contains(low, "claude"):
		return "3p"
	}
	fields := strings.Fields(low)
	if len(fields) > 0 {
		if s := slugifyToken(fields[0]); s != "" {
			return s
		}
	}
	return "group"
}

func slugifyToken(s string) string {
	var b strings.Builder
	lastDash := false
	for _, r := range strings.ToLower(strings.TrimSpace(s)) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
			lastDash = false
		} else if !lastDash && b.Len() > 0 {
			b.WriteByte('-')
			lastDash = true
		}
	}
	return strings.Trim(b.String(), "-")
}

// ParseAgyLoginStatus parses read-only `agy login --status` output in either
// JSON or `agy 1.6.5` plaintext format ("Signed in as <email> (<method>).").
// Raw emails are hashed via account.IdentityDigest and discarded immediately.
func ParseAgyLoginStatus(raw []byte) (*AccountStatusSnapshot, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, fmt.Errorf("quota: decode agy login status: empty output")
	}
	if trimmed[0] != '{' {
		text := string(trimmed)
		if m := agySignedInLineRe.FindStringSubmatch(text); len(m) >= 2 {
			email := strings.TrimSpace(m[1])
			status := &AccountStatusSnapshot{
				AuthState:      state.AuthLoggedIn,
				IdentityDigest: account.IdentityDigest(account.ProviderAgy, email),
			}
			if len(m) >= 3 {
				if method := strings.TrimSpace(m[2]); method != "" {
					status.AuthMethod = &method
				}
			}
			return status, nil
		}
		if isAgySignedOut(text) {
			return &AccountStatusSnapshot{AuthState: state.AuthLoggedOut}, nil
		}
		return nil, fmt.Errorf("quota: decode agy login status: unrecognized plaintext format")
	}
	var payload struct {
		LoggedIn        json.RawMessage `json:"loggedIn"`
		LoggedInSnake   json.RawMessage `json:"logged_in"`
		Authenticated   json.RawMessage `json:"authenticated"`
		IsAuthenticated json.RawMessage `json:"isAuthenticated"`
		Email           json.RawMessage `json:"email"`
		UserEmail       json.RawMessage `json:"userEmail"`
		User            struct {
			Email json.RawMessage `json:"email"`
		} `json:"user"`
		Plan           json.RawMessage `json:"plan"`
		PlanType       json.RawMessage `json:"planType"`
		Tier           json.RawMessage `json:"tier"`
		AuthMethod     json.RawMessage `json:"authMethod"`
		AuthMethodSn   json.RawMessage `json:"auth_method"`
		ExpiresAt      json.RawMessage `json:"expiresAt"`
		LoginExpiresAt json.RawMessage `json:"loginExpiresAt"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, fmt.Errorf("quota: decode agy login status: %w", err)
	}
	status := &AccountStatusSnapshot{
		AuthState:  authStateFromBool(firstNonNilBool(payload.LoggedIn, payload.LoggedInSnake, payload.Authenticated, payload.IsAuthenticated)),
		PlanType:   normalizePlan(firstNonNilString(payload.PlanType, payload.Plan, payload.Tier)),
		AuthMethod: firstNonNilString(payload.AuthMethod, payload.AuthMethodSn),
	}
	if exp := ParseResetTimeJSON(payload.LoginExpiresAt); exp != nil {
		status.LoginExpiresAt = exp
	} else {
		status.LoginExpiresAt = ParseResetTimeJSON(payload.ExpiresAt)
	}
	if email := firstNonNilString(payload.Email, payload.UserEmail, payload.User.Email); email != nil {
		status.IdentityDigest = account.IdentityDigest(account.ProviderAgy, *email)
	}
	return status, nil
}

// ParseAgyModels parses `agy models` output in either JSON
// ({models:[...]}, {data:[...]}, or {command:{data:{models:[...]}}}) or
// `agy 1.6.5` tab-separated plaintext lines ("<id>\t<display name>").
func ParseAgyModels(raw []byte) ([]ModelInfo, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return []ModelInfo{}, nil
	}
	if trimmed[0] != '{' && trimmed[0] != '[' {
		var out []ModelInfo
		for _, line := range strings.Split(string(trimmed), "\n") {
			line = strings.TrimSpace(line)
			if line == "" || !strings.Contains(line, "\t") {
				continue
			}
			id, display, _ := strings.Cut(line, "\t")
			id = strings.TrimSpace(id)
			if id == "" {
				continue
			}
			out = append(out, ModelInfo{
				ID:          id,
				DisplayName: strings.TrimSpace(display),
				Provider:    string(account.ProviderAgy),
			})
		}
		if len(out) == 0 {
			return nil, fmt.Errorf("quota: decode agy models: no model rows found")
		}
		return out, nil
	}
	var env struct {
		Models  []agyModelWire `json:"models"`
		Data    []agyModelWire `json:"data"`
		Command struct {
			Data struct {
				Models []agyModelWire `json:"models"`
			} `json:"data"`
		} `json:"command"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, fmt.Errorf("quota: decode agy models: %w", err)
	}
	items := env.Models
	if len(items) == 0 {
		items = env.Data
	}
	if len(items) == 0 {
		items = env.Command.Data.Models
	}
	out := make([]ModelInfo, 0, len(items))
	for _, it := range items {
		idPtr := firstNonNilString(it.ID, it.Model, it.Slug)
		if idPtr == nil {
			continue
		}
		info := ModelInfo{
			ID:         *idPtr,
			IsDefault:  firstNonNilBool(it.IsDefault, it.IsDefaultSnake),
			Hidden:     StrictBool(it.Hidden),
			MaxContext: firstNonNilInt64(it.MaxContext, it.ContextWindow),
			Provider:   string(account.ProviderAgy),
		}
		if dn := firstNonNilString(it.DisplayName, it.DisplayNameSnake, it.Name); dn != nil {
			info.DisplayName = *dn
		}
		if desc := StrictString(it.Description); desc != nil {
			info.Description = *desc
		}
		out = append(out, info)
	}
	return out, nil
}

type agyModelWire struct {
	ID               json.RawMessage `json:"id"`
	Model            json.RawMessage `json:"model"`
	Slug             json.RawMessage `json:"slug"`
	Name             json.RawMessage `json:"name"`
	DisplayName      json.RawMessage `json:"displayName"`
	DisplayNameSnake json.RawMessage `json:"display_name"`
	Description      json.RawMessage `json:"description"`
	IsDefault        json.RawMessage `json:"isDefault"`
	IsDefaultSnake   json.RawMessage `json:"is_default"`
	Hidden           json.RawMessage `json:"hidden"`
	MaxContext       json.RawMessage `json:"maxContext"`
	ContextWindow    json.RawMessage `json:"contextWindow"`
}

func authStateFromBool(b *bool) state.AuthState {
	if b == nil {
		return state.AuthUnknown
	}
	if *b {
		return state.AuthLoggedIn
	}
	return state.AuthLoggedOut
}
