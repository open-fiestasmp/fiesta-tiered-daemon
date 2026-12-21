// Package recall installs a verified Tier 2 bundle without overwriting local
// files. Callers must exclude other writers to the region during installation.
package recall

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/localspace"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
)

type Index interface {
	Get(index.Key) (index.Region, error)
	Manifest(index.Key) ([]index.BundleFile, error)
	BeginRecall(index.Key, time.Time) error
	CommitRecall(index.Key, int64, string, time.Time) error
}

type Fetcher interface {
	Fetch(context.Context, index.Key, string, string, *localspace.Ledger) (objectstore.Prepared, error)
}

// Restorer serializes recalls for a dimension. Its caller must also exclude
// other processes and filesystem writers for the duration of a recall.
type Restorer struct {
	Index       Index
	Source      Fetcher
	Ledger      *localspace.Ledger
	StagingRoot string
	Roots       map[string]string
	mu          sync.Mutex
	locks       map[index.Key]*regionLock
}

type regionLock struct {
	gate chan struct{}
	refs int
}

// RestoreAt ensures startup recovery uses the same backing root as its guard.
func (r *Restorer) RestoreAt(ctx context.Context, root string, key index.Key) error {
	if r == nil || !validRoot(root) || r.Roots[key.Dimension] != root {
		return errors.New("recall root does not match the guarded backing root")
	}
	return r.Restore(ctx, key)
}

func (r *Restorer) Restore(ctx context.Context, key index.Key) (err error) {
	if r == nil || r.Index == nil || r.Source == nil || r.Ledger == nil {
		return errors.New("recall is not configured")
	}
	root, ok := r.Roots[key.Dimension]
	if !ok || !validRoot(root) || !validRoot(r.StagingRoot) {
		return errors.New("clean absolute dimension and staging roots are required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	unlock, err := r.lock(ctx, key)
	if err != nil {
		return err
	}
	defer unlock()
	region, err := r.Index.Get(key)
	if err != nil {
		return err
	}
	if region.Tier == index.India && region.State == index.Active && !region.RemoteReady && !region.PendingReady {
		return nil
	}
	if region.Tier != index.USA || !region.RemoteReady || region.PendingReady ||
		(region.State != index.Warm && region.State != index.RecallingT1) ||
		region.SHA256 == "" || region.SHA256 != region.StoredSHA256 {
		return errors.New("region is not a recoverable Tier 2 bundle")
	}
	files, err := r.Index.Manifest(key)
	if err != nil {
		return err
	}
	if len(files) == 0 || index.BundleManifestHash(files) != region.SHA256 {
		return errors.New("indexed recall manifest does not match the trusted bundle")
	}
	prepared, err := r.Source.Fetch(ctx, key, r.StagingRoot, region.SHA256, r.Ledger)
	if err != nil {
		return fmt.Errorf("fetch recall bundle: %w", err)
	}
	cleaned := false
	defer func() {
		if !cleaned {
			err = errors.Join(err, prepared.Cleanup())
		}
	}()
	if err := matchManifest(prepared.Manifest, key, files, region); err != nil {
		return err
	}
	installer, err := openInstaller(root, prepared.Path, key, files)
	if err != nil {
		return err
	}
	defer installer.Close()
	// The marker must be durable before the first local file is installed.
	if region.State == index.Warm {
		if err := r.Index.BeginRecall(key, time.Now()); err != nil {
			return fmt.Errorf("begin recall: %w", err)
		}
	}
	if err := installer.Install(ctx); err != nil {
		return fmt.Errorf("install recall bundle: %w", err)
	}
	// Installed hard links and directory entries are durable. Release the
	// stage before publishing ACTIVE so cleanup failures remain recoverable.
	cleaned = true
	if err := prepared.Cleanup(); err != nil {
		return fmt.Errorf("clean recall stage: %w", err)
	}
	if err := r.Index.CommitRecall(key, region.RawBytes, region.SHA256, time.Now()); err != nil {
		return fmt.Errorf("commit recall: %w", err)
	}
	return nil
}

func (r *Restorer) lock(ctx context.Context, key index.Key) (func(), error) {
	r.mu.Lock()
	if r.locks == nil {
		r.locks = make(map[index.Key]*regionLock)
	}
	lock := r.locks[key]
	if lock == nil {
		lock = &regionLock{gate: make(chan struct{}, 1)}
		r.locks[key] = lock
	}
	lock.refs++
	r.mu.Unlock()
	drop := func() {
		r.mu.Lock()
		lock.refs--
		if lock.refs == 0 {
			delete(r.locks, key)
		}
		r.mu.Unlock()
	}
	select {
	case lock.gate <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-lock.gate
			drop()
			return nil, err
		}
		return func() { <-lock.gate; drop() }, nil
	case <-ctx.Done():
		drop()
		return nil, ctx.Err()
	}
}

func matchManifest(manifest objectstore.Manifest, key index.Key, files []index.BundleFile, region index.Region) error {
	if manifest.Version != 1 || manifest.Dimension != key.Dimension || manifest.RegionX != key.RegionX ||
		manifest.RegionZ != key.RegionZ || manifest.BundleSHA256 != region.SHA256 ||
		manifest.RawBytes != region.RawBytes || len(manifest.Files) != len(files) {
		return errors.New("fetched recall manifest does not match the index")
	}
	converted := make([]index.BundleFile, 0, len(manifest.Files))
	for _, f := range manifest.Files {
		converted = append(converted, index.BundleFile{Component: f.Component, Filename: f.Filename,
			RawBytes: f.RawBytes, SHA256: f.SHA256, Mode: f.Mode, ModTime: f.ModTime})
	}
	if index.BundleManifestHash(converted) != region.SHA256 {
		return errors.New("fetched recall members do not match the index")
	}
	return nil
}
