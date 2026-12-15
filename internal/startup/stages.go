package startup

import (
	"context"
	"errors"
	"fmt"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/localspace"
)

type RegionReader interface {
	Get(index.Key) (index.Region, error)
}

// RecoverStages runs before opening the writer ledger or mounting any worlds.
// The owner must cover all tier writers. Each verifier must hold the matching
// authoritative object against removal until its lease closes.
func RecoverStages(ctx context.Context, owner *Owner, path string, minFree uint64, regions RegionReader, sources map[string]localspace.SourceVerifier) (err error) {
	if regions == nil || len(sources) == 0 {
		return errors.New("region index and source verifiers are required")
	}
	lease, err := owner.Hold()
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, lease.Close()) }()
	if err := ctx.Err(); err != nil {
		return err
	}
	ledger, err := localspace.OpenRecovery(path, minFree)
	if err != nil {
		return fmt.Errorf("open exclusive recovery ledger: %w", err)
	}
	defer func() { err = errors.Join(err, ledger.Close()) }()
	records, err := ledger.List(ctx)
	if err != nil {
		return err
	}
	for _, record := range records {
		verify := func(ctx context.Context, ref localspace.Reference) (localspace.SourceLease, error) {
			// Tier 3 is not enabled until its remote source has a verified lease.
			if ref.Source != "tier2" && ref.Source != "local" {
				return nil, errors.New("unsupported recall source")
			}
			source := sources[ref.Source]
			if source == nil {
				return nil, errors.New("recall source verifier is missing")
			}
			key := index.Key{Dimension: ref.Dimension, RegionX: ref.RegionX, RegionZ: ref.RegionZ}
			region, err := regions.Get(key)
			if err != nil {
				return nil, fmt.Errorf("read recall source marker: %w", err)
			}
			if !matchesRecallSource(region, key, ref) {
				return nil, errors.New("recall source no longer matches the durable Tier 2 marker")
			}
			object, err := source(ctx, ref)
			if err != nil || object == nil {
				if object != nil {
					err = errors.Join(err, object.Close())
				}
				return nil, errors.Join(errors.New("verify recall source"), err)
			}
			current, err := regions.Get(key)
			if err != nil || !matchesRecallSource(current, key, ref) {
				return nil, errors.Join(errors.New("recall source marker changed during verification"), err, object.Close())
			}
			return object, nil
		}
		if err := ledger.Recover(ctx, record.ID, verify); err != nil {
			return fmt.Errorf("recover recall reservation %s: %w", record.ID, err)
		}
	}
	return nil
}

func matchesRecallSource(region index.Region, key index.Key, ref localspace.Reference) bool {
	return region.Key == key && region.Tier == index.USA &&
		(region.State == index.Warm || region.State == index.RecallingT1) &&
		region.RemoteReady && !region.PendingReady && region.SHA256 == ref.BundleSHA256 &&
		region.StoredSHA256 == ref.BundleSHA256
}
