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

type RecallRestorer interface {
	Restore(context.Context, index.Key) error
}

// StartupReconciler must run before FUSE or Paper can access the world, while
// other tier writers are stopped. Unsupported states fail closed.
type StartupReconciler struct {
	Index  InFlightIndex
	Mover  *Mover
	Recall RecallRestorer
	Roots  map[string]string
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
		move := region.State == index.MigratingT2 && region.Tier == index.India
		recall := region.State == index.RecallingT1 && region.Tier == index.USA &&
			region.RemoteReady && !region.PendingReady && r.Recall != nil
		if !move && !recall {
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
		switch region.State {
		case index.MigratingT2:
			if _, err := r.Mover.Move(ctx, r.Roots[region.Dimension], region.Key); err != nil {
				return fmt.Errorf("recover %s region %d,%d before mount: %w", region.Dimension, region.RegionX, region.RegionZ, err)
			}
		case index.RecallingT1:
			if err := r.Recall.Restore(ctx, region.Key); err != nil {
				return fmt.Errorf("recall %s region %d,%d before mount: %w", region.Dimension, region.RegionX, region.RegionZ, err)
			}
		}
		current, err := r.Index.Get(region.Key)
		if err != nil {
			return fmt.Errorf("verify recovered %s region %d,%d: %w", region.Dimension, region.RegionX, region.RegionZ, err)
		}
		moved := region.State == index.MigratingT2 && current.Tier == index.USA &&
			current.State == index.Warm && current.RemoteReady && !current.PendingReady
		restored := region.State == index.RecallingT1 && current.Tier == index.India &&
			current.State == index.Active && !current.RemoteReady && !current.PendingReady
		if !moved && !restored {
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
