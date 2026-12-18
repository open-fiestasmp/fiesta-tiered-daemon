//go:build linux

package tierdaemon

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/chunkylock"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/eviction"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/procscan"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/quota"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/transfer"
)

// PilotMaxBytes bounds an individual explicitly requested transfer.
const PilotMaxBytes int64 = 64 << 20

// ErrPilotDeferred indicates that the move was refused before staging began.
var ErrPilotDeferred = errors.New("pilot deferred before staging")

// Pilot moves at most one region bundle. All world writers must use the
// verified integration and barriers, even when AllowPilot is enabled.
func (r *Runtime) Pilot(ctx context.Context, key index.Key) (transfer.Result, error) {
	return r.pilotRegion(ctx, key, pilotIdleTime)
}

func (r *Runtime) pilotRegion(ctx context.Context, key index.Key, idleTTL time.Duration) (transfer.Result, error) {
	if r == nil {
		return transfer.Result{}, errors.New("runtime is required")
	}
	if idleTTL <= 0 {
		return transfer.Result{}, errors.New("positive pilot idle duration is required")
	}
	r.lifetime.RLock()
	defer r.lifetime.RUnlock()
	r.pilot.Lock()
	defer r.pilot.Unlock()
	if r.closing || !r.cfg.AllowPilot || r.mounts == nil || r.offline != nil {
		return transfer.Result{}, errors.New("explicit pilot is disabled or runtime is not ready")
	}
	if err := ctx.Err(); err != nil {
		return transfer.Result{}, err
	}
	_, ok := r.roots[key.Dimension]
	if !ok {
		return transfer.Result{}, errors.New("invalid pilot dimension")
	}
	region, err := r.index.Get(key)
	if err != nil {
		return transfer.Result{}, err
	}
	if region.Tier != index.India || region.State != index.Active || region.Pinned ||
		region.RemoteReady || region.PendingReady || region.LastAccessed.IsZero() ||
		time.Since(region.LastAccessed) < idleTTL {
		return transfer.Result{}, fmt.Errorf("%w: requires an unpinned local region idle for the required duration", ErrPilotDeferred)
	}
	files, err := bundle.ScanRegionBounded(ctx, r.cfg.Backing[key.Dimension], key, PilotMaxBytes)
	if errors.Is(err, bundle.ErrRegionTooLarge) {
		return transfer.Result{}, fmt.Errorf("%w: %v", ErrPilotDeferred, err)
	}
	if err != nil {
		return transfer.Result{}, err
	}
	var size int64
	for _, file := range files {
		if file.RawBytes <= 0 || file.RawBytes > PilotMaxBytes-size {
			return transfer.Result{}, errors.New("pilot bundle exceeds the 64 MiB limit")
		}
		size += file.RawBytes
	}
	if size == 0 {
		return transfer.Result{}, errors.New("pilot bundle is empty")
	}
	limits := r.index.Tier2Limits()
	if _, err := r.index.GetQuota(index.USA); errors.Is(err, index.ErrNotFound) {
		if err := r.index.ConfigureQuota(index.USA, limits.Hard, limits.High, 0); err != nil {
			return transfer.Result{}, err
		}
	} else if err != nil {
		return transfer.Result{}, err
	}
	if _, err := quota.RefreshTier2AccountUsage(ctx, r.store, r.index, r.cfg.AccountRoot); err != nil {
		return transfer.Result{}, fmt.Errorf("refresh remote usage: %w", err)
	}
	guard := &transfer.RemoteQuotaGuard{Transport: r.cfg.Remote, AccountRoot: r.cfg.AccountRoot, Tier2LimitBytes: limits.Hard,
		Base: r.writerGuard(key.Dimension)}
	var paths []string
	for _, file := range files {
		paths = append(paths, filepath.Join(r.cfg.Backing[key.Dimension], file.Component, file.Filename))
	}
	// Avoid staging a copy if the live guard cannot be acquired at all.
	// The mover acquires it again and checks fresh evidence before removal.
	permit, err := guard.Acquire(ctx, key, paths)
	if err != nil {
		if errors.Is(err, chunkylock.ErrBusy) || errors.Is(err, transfer.ErrPaperBusy) || errors.Is(err, transfer.ErrPaperUnavailable) {
			return transfer.Result{}, fmt.Errorf("%w: preflight guard: %w", ErrPilotDeferred, err)
		}
		return transfer.Result{}, fmt.Errorf("preflight pilot guard: %w", err)
	}
	if permit == nil {
		return transfer.Result{}, errors.New("pilot guard returned no permit")
	}
	evidence, snapshotErr := permit.Snapshot(ctx)
	closeErr := permit.Close()
	if err := errors.Join(snapshotErr, closeErr); err != nil {
		return transfer.Result{}, fmt.Errorf("verify or release pilot preflight guard: %w", err)
	}
	evidence.Now, evidence.IdleTTL = time.Now(), idleTTL
	decision := eviction.EvaluateReadyRemoval(key, paths, region.LastAccessed, evidence)
	if !decision.Eligible {
		return transfer.Result{}, fmt.Errorf("%w: %s", ErrPilotDeferred, strings.Join(decision.Reasons, "; "))
	}
	mover := &transfer.Mover{Index: r.index, Tier2: boundedStore{r.store}, Guard: guard,
		Source: transfer.FilesystemSourceRemover{}, IdleTTL: idleTTL, MaxBytes: PilotMaxBytes}
	return mover.Move(ctx, r.cfg.Backing[key.Dimension], key)
}

func (r *Runtime) writerGuard(dimension string) transfer.Guard {
	var mounts []procscan.Mount
	for _, component := range components {
		mounts = append(mounts, procscan.Mount{
			Visible: filepath.Join(r.cfg.Visible[dimension], component),
			Backing: filepath.Join(r.cfg.Backing[dimension], component),
		})
	}
	paper := &transfer.PaperGuard{ControlDirectory: r.cfg.ControlDirectory, Dimension: dimension,
		VisibleRoot: r.cfg.Visible[dimension], BackingRoot: r.cfg.Backing[dimension], Roots: r.roots[dimension]}
	return &transfer.ChunkyGuard{Lock: r.chunky, Base: &transfer.DescriptorGuard{Base: paper, Mounts: mounts}}
}

type boundedStore struct{ remoteStore }

func (s boundedStore) Put(ctx context.Context, root string, key index.Key) (objectstore.Manifest, error) {
	return s.PutBounded(ctx, root, key, PilotMaxBytes)
}
