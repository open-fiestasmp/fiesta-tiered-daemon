package transfer

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/eviction"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/osquota"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/sftptransport"
)

// RemoteQuotaGuard collects the OS quota from the pinned Tier 2 host.
type RemoteQuotaGuard struct {
	Base            Guard
	Transport       sftptransport.Config
	AccountRoot     string
	Tier2LimitBytes int64
}

func (g *RemoteQuotaGuard) Acquire(ctx context.Context, key index.Key, paths []string) (Permit, error) {
	if g == nil || g.Base == nil || g.AccountRoot == "" {
		return nil, errors.New("remote quota guard is not configured")
	}
	if err := g.Transport.Validate(); err != nil {
		return nil, err
	}
	// Measure before blocking admissions or holding FUSE and Chunky locks.
	limits, err := index.Tier2LimitsFor(g.Tier2LimitBytes)
	if err != nil {
		return nil, err
	}
	proof, err := osquota.CollectRemoteBtrfsSimpleQuota(ctx, g.Transport, g.AccountRoot, limits.Hard)
	if err != nil {
		return nil, fmt.Errorf("collect remote Tier 2 quota: %w", err)
	}
	permit, err := g.Base.Acquire(ctx, key, paths)
	if err != nil {
		return nil, err
	}
	if permit == nil {
		return nil, errors.New("base guard returned no permit")
	}
	return &remoteQuotaPermit{Permit: permit, proof: proof}, nil
}

type remoteQuotaPermit struct {
	Permit
	proof osquota.Proof
}

func (p *remoteQuotaPermit) Snapshot(ctx context.Context) (eviction.Evidence, error) {
	at := p.proof.MeasuredAt()
	if at.IsZero() || time.Since(at) > eviction.FreshEvidenceAge {
		return eviction.Evidence{}, errors.New("remote quota proof expired while acquiring the guard")
	}
	evidence, err := p.Permit.Snapshot(ctx)
	if err != nil {
		return eviction.Evidence{}, err
	}
	evidence.OSQuota = p.proof
	evidence.OSQuotaPath = p.proof.Path()
	return evidence, nil
}

func verifyRemoteQuota(store Tier2Store, evidence eviction.Evidence, now time.Time, limits index.Tier2Limits) error {
	configured, err := index.Tier2LimitsFor(limits.Hard)
	if err != nil || configured != limits {
		return errors.New("invalid configured Tier 2 limits")
	}
	remote, ok := store.(interface {
		RemoteLocation() (string, string, string)
	})
	if !ok {
		return errors.New("Tier 2 store has no verified remote quota identity")
	}
	host, root, account := remote.RemoteLocation()
	if host == "" || root == "" || account == "" || evidence.OSQuota.Authority() != host ||
		evidence.OSQuota.TierRoot() != root || evidence.OSQuota.Path() != account {
		return errors.New("quota proof does not match the Tier 2 host and root")
	}
	at := evidence.OSQuota.MeasuredAt()
	if at.IsZero() || at.After(now) || now.Sub(at) > eviction.FreshEvidenceAge ||
		evidence.OSQuota.LimitBytes() != limits.Hard {
		return errors.New("remote quota proof is stale or has the wrong limit")
	}
	return nil
}
