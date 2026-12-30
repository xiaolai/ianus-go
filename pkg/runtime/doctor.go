package runtime

import (
	"context"
	"os/exec"
	"runtime"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/approval"
	"github.com/xiaolai/ianus-go/pkg/journal"
)

func (rt *Runtime) buildDoctorReport(ctx context.Context) (DoctorReport, error) {
	lastSeq, err := rt.store.LastSeq(ctx)
	if err != nil {
		return DoctorReport{}, err
	}
	accounts, err := rt.ListAccounts(ctx, "")
	if err != nil {
		return DoctorReport{}, err
	}
	leases, err := rt.store.ListActiveLeases(ctx)
	if err != nil {
		return DoctorReport{}, err
	}
	if leases == nil {
		leases = make([]journal.LeaseRecord, 0)
	}
	goos := rt.cfg.GOOS
	if goos == "" {
		goos = runtime.GOOS
	}
	bins := make(map[string]string, 4)
	for _, p := range []account.Provider{account.ProviderCodex, account.ProviderAgy, account.ProviderGrok, account.ProviderClaude} {
		name := string(p)
		if override := rt.cfg.BinaryOverrides[p]; override != "" {
			name = override
		}
		if found, lErr := exec.LookPath(name); lErr == nil {
			bins[string(p)] = found
		} else {
			bins[string(p)] = ""
		}
	}
	return DoctorReport{
		Version:          Version,
		HomeDir:          rt.cfg.HomeDir,
		DBPath:           rt.store.Path(),
		GOOS:             goos,
		LastSeq:          lastSeq,
		StartupReport:    rt.startupReport,
		Accounts:         accounts,
		ActiveServers:    rt.ListServers(),
		ActiveLeases:     leases,
		PendingApprovals: len(rt.ListPendingApprovals(approval.Filter{})),
		Capabilities:     account.CapabilityMatrix(),
		Binaries:         bins,
	}, nil
}
