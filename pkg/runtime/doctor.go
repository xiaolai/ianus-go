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
		Binaries:         resolveDoctorBinaries(rt.cfg.BinaryOverrides),
	}, nil
}

// EmptyDoctorReport builds a read-only doctor snapshot when no runtime.db exists yet.
func EmptyDoctorReport(cfg Config) DoctorReport {
	cfg = normalizeConfig(cfg)
	goos := cfg.GOOS
	if goos == "" {
		goos = runtime.GOOS
	}
	return DoctorReport{
		Version:          Version,
		HomeDir:          cfg.HomeDir,
		DBPath:           cfg.DBPath,
		GOOS:             goos,
		LastSeq:          0,
		Accounts:         []account.Account{},
		ActiveServers:    []ServerInfo{},
		ActiveLeases:     []journal.LeaseRecord{},
		PendingApprovals: 0,
		Capabilities:     account.CapabilityMatrix(),
		Binaries:         resolveDoctorBinaries(cfg.BinaryOverrides),
	}
}

func resolveDoctorBinaries(overrides map[account.Provider]string) map[string]string {
	providers := []account.Provider{
		account.ProviderCodex,
		account.ProviderAgy,
		account.ProviderGrok,
		account.ProviderClaude,
		account.ProviderGemini,
	}
	bins := make(map[string]string, len(providers))
	for _, p := range providers {
		name := string(p)
		if override := overrides[p]; override != "" {
			name = override
		}
		if found, lErr := exec.LookPath(name); lErr == nil {
			bins[string(p)] = found
		} else {
			bins[string(p)] = ""
		}
	}
	return bins
}
