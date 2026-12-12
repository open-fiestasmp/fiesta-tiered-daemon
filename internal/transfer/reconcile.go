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

type RecallReconciler interface {
	RestoreForStartup(context.Context, index.Key) error
}

type Tier3MoveReconciler interface {
	Move(context.Context, index.Key) (Result, error)
}

// StartupReconciler must run before FUSE or Paper can access the world, while
// other tier writers are stopped. A recall tier is usable only when its
// injected recovery path is configured and the index accepts that tier.
type StartupReconciler struct {
	Index   InFlightIndex
	Mover   *Mover
	Recall  RecallReconciler
	Archive Tier3MoveReconciler
	Roots   map[string]string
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
		switch region.State {
		case index.MigratingT2:
			if region.Tier != index.India {
				return fmt.Errorf("cannot mount world with unresolved %s region %s/%d/%d", region.State, region.Dimension, region.RegionX, region.RegionZ)
			}
			if _, ok := r.Roots[region.Dimension]; !ok || !filepath.IsAbs(r.Roots[region.Dimension]) {
				return fmt.Errorf("missing absolute Tier 1 root for %s", region.Dimension)
			}
		case index.MigratingT3:
			if region.Tier != index.USA || r.Archive == nil {
				return fmt.Errorf("cannot mount world with unresolved %s region %s/%d/%d", region.State, region.Dimension, region.RegionX, region.RegionZ)
			}
		case index.RecallingT1:
			if (region.Tier != index.USA && region.Tier != index.Drive) || r.Recall == nil {
				return fmt.Errorf("cannot mount world with unresolved %s region %s/%d/%d", region.State, region.Dimension, region.RegionX, region.RegionZ)
			}
			if _, ok := r.Roots[region.Dimension]; !ok || !filepath.IsAbs(r.Roots[region.Dimension]) {
				return fmt.Errorf("missing absolute Tier 1 root for %s", region.Dimension)
			}
		default:
			return fmt.Errorf("cannot mount world with unresolved %s region %s/%d/%d", region.State, region.Dimension, region.RegionX, region.RegionZ)
		}
	}
	for _, region := range pending {
		if err := ctx.Err(); err != nil {
			return err
		}
		if region.State == index.MigratingT2 {
			root := r.Roots[region.Dimension]
			if _, err := r.Mover.Move(ctx, root, region.Key); err != nil {
				return fmt.Errorf("recover %s region %d,%d before mount: %w", region.Dimension, region.RegionX, region.RegionZ, err)
			}
		} else if region.State == index.MigratingT3 {
			if _, err := r.Archive.Move(ctx, region.Key); err != nil {
				return fmt.Errorf("recover Tier 3 archive %s region %d,%d before mount: %w", region.Dimension, region.RegionX, region.RegionZ, err)
			}
		} else if err := r.Recall.RestoreForStartup(ctx, region.Key); err != nil {
			return fmt.Errorf("recover %s region %d,%d before mount: %w", region.Dimension, region.RegionX, region.RegionZ, err)
		}
		current, err := r.Index.Get(region.Key)
		if err != nil {
			return fmt.Errorf("verify recovered %s region %d,%d: %w", region.Dimension, region.RegionX, region.RegionZ, err)
		}
		if region.State == index.MigratingT2 {
			if current.Tier != index.USA || current.State != index.Warm || !current.RemoteReady || current.PendingReady {
				return fmt.Errorf("recovery left %s region %d,%d unresolved", region.Dimension, region.RegionX, region.RegionZ)
			}
		} else if region.State == index.MigratingT3 {
			if current.Tier != index.Drive || current.State != index.Cold || !current.RemoteReady || current.PendingReady {
				return fmt.Errorf("recovery left Tier 3 archive %s region %d,%d unresolved", region.Dimension, region.RegionX, region.RegionZ)
			}
		} else if current.Tier != index.India || current.State != index.Active || current.RemoteReady || current.PendingReady {
			return fmt.Errorf("recall left %s region %d,%d unresolved", region.Dimension, region.RegionX, region.RegionZ)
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
