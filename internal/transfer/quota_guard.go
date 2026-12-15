package transfer

import (
	"context"
	"errors"
	"fmt"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/eviction"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/osquota"
)

// QuotaGuard adds a fresh local Btrfs quota proof to a held permit. The
// subvolume must cover every Fiesta-managed file on the quota host. Remote
// hosts require an authenticated collector on that host.
type QuotaGuard struct {
	Base          Guard
	SubvolumePath string
	Runner        osquota.CommandRunner
}

func (g *QuotaGuard) Acquire(ctx context.Context, key index.Key, paths []string) (Permit, error) {
	if g == nil || g.Base == nil || g.SubvolumePath == "" {
		return nil, errors.New("base guard and quota subvolume are required")
	}
	permit, err := g.Base.Acquire(ctx, key, paths)
	if err != nil {
		return nil, err
	}
	if permit == nil {
		return nil, errors.New("base guard returned no permit")
	}
	runner := g.Runner
	if runner == nil {
		runner = osquota.ExecRunner{}
	}
	return &quotaPermit{Permit: permit, path: g.SubvolumePath, runner: runner}, nil
}

type quotaPermit struct {
	Permit
	path   string
	runner osquota.CommandRunner
}

func (p *quotaPermit) Snapshot(ctx context.Context) (eviction.Evidence, error) {
	evidence, err := p.Permit.Snapshot(ctx)
	if err != nil {
		return eviction.Evidence{}, err
	}
	proof, err := osquota.CollectBtrfsSimpleQuota(ctx, p.runner, p.path, index.Tier2HardLimit)
	if err != nil {
		return eviction.Evidence{}, fmt.Errorf("collect enforced Tier 2 quota: %w", err)
	}
	evidence.OSQuota = proof
	evidence.OSQuotaPath = p.path
	return evidence, nil
}
