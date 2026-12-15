package transfer

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/eviction"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
)

type RetirementIndex interface {
	Get(index.Key) (index.Region, error)
	Retirements() ([]index.Retirement, error)
	CompleteRetirement(index.Retirement) error
}

// Retirer removes a retained Tier 2 copy only after checking the complete
// local copy under the same writer barriers used for eviction. All writers
// and cleanup calls must share those barriers.
type Retirer struct {
	Index   RetirementIndex
	Store   Tier2Store
	Guard   Guard
	IdleTTL time.Duration
	mu      sync.Mutex
}

func (r *Retirer) Retire(ctx context.Context, root string, requested index.Retirement) (err error) {
	if r == nil || r.Index == nil || r.Store == nil || r.Guard == nil || requested.Tier != index.USA {
		return errors.New("Tier 2 retirement requires an index, store and held guard")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	current, err := r.Index.Get(requested.Key)
	if err != nil {
		return err
	}
	if current.Tier != index.India || current.State != index.Active || current.RemoteReady || current.PendingReady {
		return errors.New("retirement requires an active local region")
	}
	records, err := r.Index.Retirements()
	if err != nil {
		return err
	}
	found := false
	for _, record := range records {
		if record.Key == requested.Key && record.Tier == requested.Tier &&
			record.StoredBytes == requested.StoredBytes && record.StoredSHA256 == requested.StoredSHA256 {
			found = true
			break
		}
	}
	if !found {
		return index.ErrConflict
	}
	files, err := bundle.ScanRegion(ctx, root, requested.Key)
	if err != nil {
		return err
	}
	paths, err := absolutePaths(root, files)
	if err != nil {
		return err
	}
	permit, err := r.Guard.Acquire(ctx, requested.Key, paths)
	if err != nil {
		return err
	}
	if permit == nil {
		return errors.New("retirement guard returned no permit")
	}
	defer func() { err = errors.Join(err, permit.Close()) }()
	// The local copy may have changed while the barriers were being acquired.
	currentFiles, err := bundle.ScanRegion(ctx, root, requested.Key)
	if err != nil {
		return fmt.Errorf("verify local retirement copy: %w", err)
	}
	if !sameBundleFiles(files, currentFiles) || index.BundleManifestHash(currentFiles) != requested.StoredSHA256 {
		return errors.New("local copy differs from the retained bundle")
	}
	evidence, err := permit.Snapshot(ctx)
	if err != nil {
		return err
	}
	evidence.Now = time.Now()
	evidence.IdleTTL = r.IdleTTL
	if evidence.IdleTTL <= 0 {
		evidence.IdleTTL = 4 * time.Hour
	}
	decision := eviction.EvaluateReadyRemoval(requested.Key, paths, current.LastAccessed, evidence)
	if !decision.Eligible {
		return fmt.Errorf("retirement guard denied: %v", decision.Reasons)
	}
	// Removal is idempotent when an earlier attempt lost its acknowledgement.
	if err := r.Store.RemoveVerified(ctx, requested.Key, requested.StoredSHA256); err != nil && !errors.Is(err, objectstore.ErrObjectAbsent) {
		return fmt.Errorf("remove retained copy: %w", err)
	}
	if err := r.Index.CompleteRetirement(requested); err != nil {
		return fmt.Errorf("record retained-copy removal: %w", err)
	}
	return nil
}
