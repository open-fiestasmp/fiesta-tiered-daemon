package transfer

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
)

type InFlightIndex interface {
	InFlightMoves() ([]index.Region, error)
	Get(index.Key) (index.Region, error)
}

// StartupReconciler must run before FUSE or Paper can access the world, while
// other tier writers are stopped. Tier 3 and recall recovery fail closed until
// their recovery paths are implemented.
type StartupReconciler struct {
	Index InFlightIndex
	Mover *Mover
	Roots map[string]string
}

func (r *StartupReconciler) Reconcile(ctx context.Context) error {
	if r == nil || r.Index == nil || r.Mover == nil || len(r.Roots) == 0 {
		return errors.New("startup recovery index, mover, and dimension roots are required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	pending, err := r.Index.InFlightMoves()
	if err != nil {
		return fmt.Errorf("list interrupted region moves: %w", err)
	}
	for _, region := range pending {
		if region.State != index.MigratingT2 || region.Tier != index.India {
			return fmt.Errorf("cannot mount world with unresolved %s region %s/%d/%d", region.State, region.Dimension, region.RegionX, region.RegionZ)
		}
		root, ok := r.Roots[region.Dimension]
		if !ok || !filepath.IsAbs(root) {
			return fmt.Errorf("missing absolute Tier 1 root for %s", region.Dimension)
		}
	}
	for _, region := range pending {
		if err := ctx.Err(); err != nil {
			return err
		}
		root := r.Roots[region.Dimension]
		if _, err := r.Mover.Move(ctx, root, region.Key); err != nil {
			return fmt.Errorf("recover %s region %d,%d before mount: %w", region.Dimension, region.RegionX, region.RegionZ, err)
		}
		current, err := r.Index.Get(region.Key)
		if err != nil {
			return fmt.Errorf("verify recovered %s region %d,%d: %w", region.Dimension, region.RegionX, region.RegionZ, err)
		}
		if current.Tier != index.USA || current.State != index.Warm || !current.RemoteReady || current.PendingReady {
			return fmt.Errorf("recovery left %s region %d,%d unresolved", region.Dimension, region.RegionX, region.RegionZ)
		}
	}
	remaining, err := r.Index.InFlightMoves()
	if err != nil {
		return fmt.Errorf("verify startup recovery: %w", err)
	}
	if len(remaining) != 0 {
		return fmt.Errorf("startup recovery left %d in-flight region moves", len(remaining))
	}
	return nil
}
