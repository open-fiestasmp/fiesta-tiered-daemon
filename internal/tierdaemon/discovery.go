//go:build linux

package tierdaemon

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/chunkylock"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/eviction"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/transfer"
)

type discoveryCursor struct {
	dimension int
	after     [3]index.Key
}

var errDiscoveryGuard = errors.New("discovery writer guard requires review")

const discoveryBatchSize = 8

func discoverBatch(ctx context.Context, next func(context.Context) (index.Key, error), report func(AutomaticEvent)) error {
	for range discoveryBatchSize {
		if err := ctx.Err(); err != nil {
			return err
		}
		key, err := next(ctx)
		if report != nil && (key.Dimension != "" || err != nil) {
			state := "indexed"
			if err != nil {
				state = "discovery-deferred"
				if errors.Is(err, bundle.ErrRegionTooLarge) {
					state = "discovery-skipped"
				}
			}
			report(AutomaticEvent{State: state, Key: key, Error: err})
		}
		if errors.Is(err, errDiscoveryGuard) {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, bundle.ErrRegionTooLarge) && key.Dimension != "" {
			continue
		}
		if err != nil || key.Dimension == "" {
			return nil
		}
	}
	return nil
}

// discoverNext considers one new region per pass. Discovery reads directory
// entries only; the bundle is hashed after the writer barriers are held.
func (r *Runtime) discoverNext(ctx context.Context, cursor *discoveryCursor) (key index.Key, err error) {
	r.lifetime.RLock()
	defer r.lifetime.RUnlock()
	r.pilot.Lock()
	defer r.pilot.Unlock()
	if r.closing || !r.cfg.AllowPilot || r.mounts == nil || r.offline != nil {
		return key, errors.New("runtime is not ready for discovery")
	}
	known := make(map[index.Key]bool)
	if _, err := r.index.MatchRegionKeys(func(key index.Key) bool {
		known[key] = true
		return false
	}); err != nil {
		return key, err
	}
	for range dimensions {
		i := cursor.dimension
		cursor.dimension = (i + 1) % len(dimensions)
		dimension := dimensions[i]
		inventory, err := bundle.Discover(ctx, r.cfg.Backing[dimension], dimension)
		if err != nil {
			return key, fmt.Errorf("discover %s: %w", dimension, err)
		}
		for _, candidate := range inventory.Keys() {
			after := cursor.after[i]
			if known[candidate] || after.Dimension != "" && (candidate.RegionX < after.RegionX ||
				candidate.RegionX == after.RegionX && candidate.RegionZ <= after.RegionZ) {
				continue
			}
			cursor.after[i] = candidate
			paths, err := inventory.Paths(candidate)
			if err != nil {
				return candidate, err
			}
			err = observeRegion(ctx, r.index, r.cfg.Backing[dimension], candidate, paths, r.writerGuard(dimension))
			return candidate, err
		}
		cursor.after[i] = index.Key{}
	}
	return key, nil
}

func observeRegion(ctx context.Context, db *index.Store, root string, key index.Key, paths []string, guard transfer.Guard) (err error) {
	if len(paths) == 0 || guard == nil {
		return errors.New("region paths and writer guard are required")
	}
	if err := checkDiscoverySize(paths); err != nil {
		return err
	}
	permit, err := guard.Acquire(ctx, key, paths)
	if err != nil {
		if !errors.Is(err, chunkylock.ErrBusy) && !errors.Is(err, transfer.ErrPaperBusy) && !errors.Is(err, transfer.ErrPaperUnavailable) {
			return errors.Join(errDiscoveryGuard, err)
		}
		return err
	}
	if permit == nil {
		return fmt.Errorf("%w: writer guard returned no permit", errDiscoveryGuard)
	}
	defer func() {
		if closeErr := permit.Close(); closeErr != nil {
			err = errors.Join(err, fmt.Errorf("%w: %v", errDiscoveryGuard, closeErr))
		}
	}()
	check := func() error {
		e, err := permit.Snapshot(ctx)
		if err != nil {
			return err
		}
		now := time.Now()
		if !e.ProximityBarrierHeld || !e.PlayerSnapshotVerified || len(e.Players) != 0 || !e.AccessVerified ||
			!e.EvictionGateHeld || !e.ChunkyBarrierHeld || !e.FDScanVerified ||
			e.ProximityBarrierAt.IsZero() || e.EvictionGateAt.IsZero() || e.ChunkyBarrierAt.IsZero() ||
			!freshDiscoveryEvidence(now, e.FDScanAt) || !freshDiscoveryEvidence(now, e.PlayerSnapshotAt) ||
			!freshDiscoveryEvidence(now, e.AccessSnapshotAt) || e.PlayerSnapshotAt.Before(e.ProximityBarrierAt) ||
			e.AccessSnapshotAt.Before(e.ProximityBarrierAt) || e.RegionAccessAt.After(now) ||
			e.FDScanAt.Before(e.EvictionGateAt) || e.FDScanAt.Before(e.ChunkyBarrierAt) ||
			e.FDScanAt.Before(e.ProximityBarrierAt) {
			return errors.New("writer barriers or descriptor evidence are unavailable")
		}
		members := make(map[string]bool, len(paths))
		for _, path := range paths {
			members[filepath.Clean(path)] = true
		}
		for _, open := range e.OpenFDPaths {
			if members[filepath.Clean(strings.TrimSuffix(open, " (deleted)"))] {
				return errors.New("region has an open file")
			}
		}
		return nil
	}
	if err := check(); err != nil {
		return err
	}
	currentPaths, err := bundle.RegionPaths(root, key)
	if err != nil || !slices.Equal(paths, currentPaths) {
		return errors.Join(errors.New("region members changed during discovery"), err)
	}
	if err := checkDiscoverySize(paths); err != nil {
		return err
	}
	files, err := bundle.ScanRegionBounded(ctx, root, key, PilotMaxBytes)
	if err != nil {
		return err
	}
	if len(files) != len(paths) {
		return errors.New("region members changed during discovery")
	}
	members := make(map[string]bool, len(paths))
	for _, path := range paths {
		members[path] = true
	}
	for _, file := range files {
		if !members[filepath.Join(root, file.Component, file.Filename)] {
			return errors.New("region members changed during discovery")
		}
	}
	if err := check(); err != nil {
		return err
	}
	currentPaths, err = bundle.RegionPaths(root, key)
	if err != nil || !slices.Equal(paths, currentPaths) {
		return errors.Join(errors.New("region members changed during discovery"), err)
	}
	// Unknown access history starts now, so this region cannot be moved
	// until it has subsequently remained idle for the full pilot interval.
	return db.InsertLocalBundle(key, files, time.Now().UTC())
}

func freshDiscoveryEvidence(now, at time.Time) bool {
	return !at.IsZero() && !at.After(now) && now.Sub(at) <= eviction.FreshEvidenceAge
}

func checkDiscoverySize(paths []string) error {
	// Oversized regions cannot be moved by the bounded pilot.
	var size int64
	for _, path := range paths {
		info, err := os.Lstat(path)
		if err != nil || !info.Mode().IsRegular() || info.Size() <= 0 {
			return errors.New("region is unavailable")
		}
		if info.Size() > PilotMaxBytes-size {
			return bundle.ErrRegionTooLarge
		}
		size += info.Size()
	}
	return nil
}
