package main

import (
	"fmt"
	"io"
	"math"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/xiaolai/ianus-go/pkg/quota"
)

func printProbeTable(w io.Writer, obs []quota.Observation, modes map[string]string) {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "ACCOUNT\tPROVIDER\tMODE\tSOURCE\tAVAIL\tAUTH\tPLAN\tWINDOWS\tCREDITS\tMODELS\tFRESH\tCOOLDOWN")
	var errs []string
	for _, o := range obs {
		mode := modes[o.AccountID]
		if mode == "" {
			mode = "-"
		}
		auth := "unknown"
		plan := "unknown"
		if o.AccountStatus != nil {
			auth = o.AccountStatus.AuthState.String()
			if o.AccountStatus.PlanType != nil && strings.TrimSpace(*o.AccountStatus.PlanType) != "" {
				plan = *o.AccountStatus.PlanType
			}
		}
		fresh := "-"
		if o.ObservedAt != nil {
			if o.Stale {
				fresh = "STALE"
			} else {
				fresh = "FRESH"
			}
		}
		models := "-"
		if len(o.Models) > 0 {
			models = fmt.Sprintf("%d", len(o.Models))
		}
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			o.AccountID, o.Provider, mode, o.Source, o.Availability,
			auth, plan, formatProbeWindows(o.Windows), formatProbeCredits(o.Balance),
			models, fresh, formatProbeCooldown(o.Cooldown))
		if o.Error != "" {
			errs = append(errs, fmt.Sprintf("  %s: %s", o.AccountID, o.Error))
		}
	}
	_ = tw.Flush()
	for _, line := range errs {
		_, _ = fmt.Fprintln(w, line)
	}
}

func formatProbeWindows(windows []quota.QuotaWindow) string {
	if len(windows) == 0 {
		return "unknown"
	}
	parts := make([]string, 0, len(windows))
	for _, win := range windows {
		val := "unknown"
		if win.RemainingPct != nil {
			v := *win.RemainingPct
			switch {
			case v == 0:
				val = "0.0%"
			case math.Abs(v-math.Round(v)) < 0.05:
				val = fmt.Sprintf("%.0f%%", v)
			default:
				val = fmt.Sprintf("%.1f%%", v)
			}
		}
		parts = append(parts, fmt.Sprintf("%s=%s", win.ID, val))
	}
	return strings.Join(parts, " ")
}

func formatProbeCredits(bal *quota.BalanceSnapshot) string {
	if bal == nil {
		return "-"
	}
	if bal.Unlimited != nil && *bal.Unlimited {
		return "unlimited"
	}
	if bal.Credits != nil {
		return fmt.Sprintf("%.2f", *bal.Credits)
	}
	if bal.Available != nil {
		if *bal.Available {
			return "available"
		}
		return "none"
	}
	return "-"
}

func formatProbeCooldown(cd *quota.CooldownInfo) string {
	if cd == nil || cd.Kind == quota.CooldownNone {
		return "-"
	}
	label := "timeout"
	if cd.Kind == quota.CooldownQuota429 {
		label = "429"
	}
	if cd.Until != nil {
		return fmt.Sprintf("%s until %s", label, cd.Until.UTC().Format(time.RFC3339))
	}
	return label
}
