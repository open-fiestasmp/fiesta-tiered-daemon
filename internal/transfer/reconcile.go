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
	Reservations(index.Tier) ([]index.Reservation, error)
	MatchRegionKeys(func(index.Key) bool) ([]index.Key, error)
}

type RecallRestorer interface {
	RestoreAt(context.Context, string, index.Key) error
}

type OfflineMoveRecovery interface {
	RecoverUploadsOffline(context.Context, map[string]string) error
	RecoverOffline(context.Context, string, index.Key) error
	RecoverStagedOffline(context.Context, string, index.Key) error
}

// StartupReconciler must run before FUSE or Paper can access the world, while
// other tier writers are stopped. Unsupported states fail closed.
type StartupReconciler struct {
	Index   InFlightIndex
	Mover   OfflineMoveRecovery
	Recall  RecallRestorer
	Offline OfflineGuard
	Roots   map[string]string
}

func (r *StartupReconciler) Reconcile(ctx context.Context) error {
	if r == nil || r.Index == nil || r.Mover == nil || len(r.Roots) == 0 {
		return errors.New("startup recovery index, mover, and dimension roots are required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := r.Mover.RecoverUploadsOffline(ctx, r.Roots); err != nil {
		return fmt.Errorf("recover Tier 2 staging before mount: %w", err)
	}
	pending, err := r.Index.InFlightMoves()
	if err != nil {
		return fmt.Errorf("list interrupted region moves: %w", err)
	}
	for _, region := range pending {
		move := region.State == index.MigratingT2 && region.Tier == index.India
		recall := region.State == index.RecallingT1 && region.Tier == index.USA &&
			region.RemoteReady && !region.PendingReady && r.Recall != nil && r.Offline != nil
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
			if err := r.Mover.RecoverOffline(ctx, r.Roots[region.Dimension], region.Key); err != nil {
				return fmt.Errorf("recover %s region %d,%d before mount: %w", region.Dimension, region.RegionX, region.RegionZ, err)
			}
		case index.RecallingT1:
			permit, err := r.Offline.AcquireOffline(ctx, r.Roots[region.Dimension], region.Key)
			if err != nil {
				return fmt.Errorf("guard offline recall: %w", err)
			}
			if permit == nil {
				return errors.New("offline recall guard returned no permit")
			}
			err = errors.Join(r.Recall.RestoreAt(ctx, r.Roots[region.Dimension], region.Key), permit.Close())
			if err != nil {
				return fmt.Errorf("recall %s region %d,%d before mount: %w", region.Dimension, region.RegionX, region.RegionZ, err)
			}
		}
		current, err := r.Index.Get(region.Key)
		if err != nil {
			return fmt.Errorf("verify recovered %s region %d,%d: %w", region.Dimension, region.RegionX, region.RegionZ, err)
		}
		moved := region.State == index.MigratingT2 && current.Tier == index.USA &&
			current.State == index.Warm && current.RemoteReady && !current.PendingReady
		rolledBack := region.State == index.MigratingT2 && !region.PendingReady &&
			current.Tier == index.India && current.State == index.Active && !current.RemoteReady && !current.PendingReady
		restored := region.State == index.RecallingT1 && current.Tier == index.India &&
			current.State == index.Active && !current.RemoteReady && !current.PendingReady
		if !moved && !rolledBack && !restored {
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
	return r.recoverReservations(ctx)
}

func (r *StartupReconciler) recoverReservations(ctx context.Context) error {
	reservations, err := r.Index.Reservations(index.USA)
	if err != nil || len(reservations) == 0 {
		return err
	}
	wanted := make(map[string]bool, len(reservations))
	for _, reservation := range reservations {
		wanted[reservation.ID] = true
	}
	keys, err := r.Index.MatchRegionKeys(func(key index.Key) bool { return wanted[reservationID(key)] })
	if err != nil {
		return fmt.Errorf("match Tier 2 reservations: %w", err)
	}
	for _, key := range keys {
		id := reservationID(key)
		if !wanted[id] {
			return errors.New("ambiguous Tier 2 reservation identity")
		}
		delete(wanted, id)
		if root, ok := r.Roots[key.Dimension]; !ok || !filepath.IsAbs(root) {
			return fmt.Errorf("missing absolute Tier 1 root for %s", key.Dimension)
		}
	}
	if len(wanted) != 0 {
		return errors.New("unrecognized Tier 2 reservations require review before mount")
	}
	for _, key := range keys {
		if err := r.Mover.RecoverStagedOffline(ctx, r.Roots[key.Dimension], key); err != nil {
			return fmt.Errorf("recover unpublished %s region %d,%d: %w", key.Dimension, key.RegionX, key.RegionZ, err)
		}
	}
	remaining, err := r.Index.Reservations(index.USA)
	if err != nil {
		return err
	}
	if len(remaining) != 0 {
		return errors.New("Tier 2 reservations remain after startup recovery")
	}
	return nil
}
