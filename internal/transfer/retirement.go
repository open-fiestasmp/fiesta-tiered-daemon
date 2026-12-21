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
	Tier2Limits() index.Tier2Limits
	GetRetirement(index.Key) (index.Retirement, error)
	CompleteRetirement(index.Retirement) error
}

// ErrRetirementDeferred means no remote removal was attempted.
var ErrRetirementDeferred = errors.New("retirement deferred before removal")

// Retirer removes a retained Tier 2 copy only after checking the complete
// local copy under the same writer barriers used for eviction. All writers
// and cleanup calls must share those barriers.
type Retirer struct {
	Index    RetirementIndex
	Store    Tier2Store
	Guard    Guard
	IdleTTL  time.Duration
	MaxBytes int64
	mu       sync.Mutex
}

func (r *Retirer) Retire(ctx context.Context, root string, requested index.Retirement) (err error) {
	if r == nil || r.Index == nil || r.Store == nil || r.Guard == nil || requested.Tier != index.USA ||
		r.MaxBytes < 0 || (r.MaxBytes > 0 && requested.StoredBytes > r.MaxBytes) {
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
	if current.Pinned {
		return fmt.Errorf("%w: region is pinned", ErrRetirementDeferred)
	}
	record, err := r.Index.GetRetirement(requested.Key)
	if err != nil {
		return err
	}
	if record.Key != requested.Key || record.Tier != requested.Tier ||
		record.StoredBytes != requested.StoredBytes || record.StoredSHA256 != requested.StoredSHA256 {
		return index.ErrConflict
	}
	scan := func() ([]index.BundleFile, error) {
		if r.MaxBytes > 0 {
			return bundle.ScanRegionBounded(ctx, root, requested.Key, r.MaxBytes)
		}
		return bundle.ScanRegion(ctx, root, requested.Key)
	}
	files, err := scan()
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
	defer func() {
		if closeErr := permit.Close(); closeErr != nil {
			err = fmt.Errorf("release retirement guard (previous result: %v): %w", err, closeErr)
		}
	}()
	// The local copy may have changed while the barriers were being acquired.
	current, err = r.Index.Get(requested.Key)
	if err != nil || current.Tier != index.India || current.State != index.Active || current.RemoteReady || current.PendingReady {
		return errors.Join(index.ErrConflict, err)
	}
	if current.Pinned {
		return fmt.Errorf("%w: region is pinned", ErrRetirementDeferred)
	}
	currentFiles, err := scan()
	if err != nil {
		return fmt.Errorf("verify local retirement copy: %w", err)
	}
	if !sameBundleFiles(files, currentFiles) || index.BundleManifestHash(currentFiles) != requested.StoredSHA256 {
		return fmt.Errorf("%w: local copy differs from the retained bundle", ErrRetirementDeferred)
	}
	evidence, err := permit.Snapshot(ctx)
	if err != nil {
		return err
	}
	evidence.Now = time.Now()
	if err := verifyRemoteQuota(r.Store, evidence, evidence.Now, r.Index.Tier2Limits()); err != nil {
		return err
	}
	evidence.IdleTTL = r.IdleTTL
	if evidence.IdleTTL <= 0 {
		evidence.IdleTTL = 4 * time.Hour
	}
	decision := eviction.EvaluateReadyRemoval(requested.Key, paths, current.LastAccessed, evidence)
	if !decision.Eligible {
		return fmt.Errorf("%w: guard denied: %v", ErrRetirementDeferred, decision.Reasons)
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
