package startup

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
)

type BootstrapIndex interface {
	Get(index.Key) (index.Region, error)
	LocalRegions(string) ([]index.Region, error)
	InFlightMoves() ([]index.Region, error)
	InsertLocalBundle(index.Key, []index.BundleFile, time.Time) error
	SetLastAccessed(index.Key, time.Time) error
}

type BootstrapGuard interface {
	AcquireOffline(context.Context, string, index.Key) (io.Closer, error)
}

type BootstrapResult struct {
	Inserted int
	Existing int
}

// BootstrapDimension inventories a stopped world. It never infers access
// history from modification times. Existing local rows are marked observed
// again because they may have been used outside FUSE. The caller must reconcile
// first and keep all writers stopped until the FUSE mounts are ready.
func BootstrapDimension(ctx context.Context, owner *Owner, guard BootstrapGuard, store BootstrapIndex, root, dimension string) (result BootstrapResult, err error) {
	if guard == nil || store == nil {
		return result, errors.New("offline guard and index are required")
	}
	lease, err := owner.Hold()
	if err != nil {
		return result, err
	}
	defer func() { err = errors.Join(err, lease.Close()) }()
	permit, err := guard.AcquireOffline(ctx, root, index.Key{Dimension: dimension})
	if err != nil {
		return result, fmt.Errorf("guard offline bootstrap: %w", err)
	}
	if permit == nil {
		return result, errors.New("offline bootstrap guard returned no permit")
	}
	defer func() { err = errors.Join(err, permit.Close()) }()
	inventory, err := bundle.Discover(ctx, root, dimension)
	if err != nil {
		return result, err
	}
	pending, err := store.InFlightMoves()
	if err != nil {
		return result, err
	}
	if len(pending) != 0 {
		return result, errors.New("reconcile in-flight operations before bootstrapping")
	}
	local, err := store.LocalRegions(dimension)
	if err != nil {
		return result, err
	}
	keys := inventory.Keys()
	present := make(map[index.Key]bool, len(keys))
	for _, key := range keys {
		present[key] = true
	}
	for _, region := range local {
		if !present[region.Key] {
			return result, fmt.Errorf("indexed local region %d,%d has no terrain on disk", region.RegionX, region.RegionZ)
		}
	}
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		region, err := store.Get(key)
		if err == nil {
			if region.Tier != index.India || region.State != index.Active || region.RemoteReady || region.PendingReady {
				return result, fmt.Errorf("local files conflict with indexed state for region %d,%d", key.RegionX, key.RegionZ)
			}
			if err := store.SetLastAccessed(key, time.Now().UTC()); err != nil {
				return result, fmt.Errorf("mark region %d,%d observed: %w", key.RegionX, key.RegionZ, err)
			}
			result.Existing++
			continue
		}
		if !errors.Is(err, index.ErrNotFound) {
			return result, err
		}
		files, err := inventory.Scan(ctx, key)
		if err != nil {
			return result, fmt.Errorf("scan region %d,%d: %w", key.RegionX, key.RegionZ, err)
		}
		if err := store.InsertLocalBundle(key, files, time.Now().UTC()); err != nil {
			return result, fmt.Errorf("index region %d,%d: %w", key.RegionX, key.RegionZ, err)
		}
		result.Inserted++
	}
	return result, nil
}
