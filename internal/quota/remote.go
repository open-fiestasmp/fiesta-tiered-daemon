package quota

import (
	"context"
	"errors"
	"path"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/sftpstore"
)

type Tier2AccountUsageSource interface {
	MeasureAccountUsage(context.Context, string) (sftpstore.Usage, error)
}

type TierUsageReporter interface {
	ReconcileTierUsage(index.Tier, int64, int64, time.Time) error
}

// RefreshTier2AccountUsage reports the remote region store and the rest of the
// Fiesta account as one quota snapshot. The source scan is read-only; callers
// must still coordinate all remote writers and schedule refreshes frequently
// enough for the index's reservation freshness check.
func RefreshTier2AccountUsage(ctx context.Context, source Tier2AccountUsageSource, reporter TierUsageReporter, accountRoot string) (sftpstore.Usage, error) {
	if source == nil || reporter == nil || !path.IsAbs(accountRoot) || path.Clean(accountRoot) != accountRoot || accountRoot == "/" {
		return sftpstore.Usage{}, errors.New("remote usage source, reporter, and clean account root are required")
	}
	if err := ctx.Err(); err != nil {
		return sftpstore.Usage{}, err
	}
	usage, err := source.MeasureAccountUsage(ctx, accountRoot)
	if err != nil {
		return sftpstore.Usage{}, err
	}
	if usage.Tier2LogicalBytes < 0 || usage.ExternalLogicalBytes < 0 || usage.MeasuredAt.IsZero() {
		return sftpstore.Usage{}, errors.New("remote usage snapshot is incomplete or invalid")
	}
	if err := reporter.ReconcileTierUsage(index.USA, usage.Tier2LogicalBytes, usage.ExternalLogicalBytes, usage.MeasuredAt); err != nil {
		return usage, err
	}
	return usage, nil
}
