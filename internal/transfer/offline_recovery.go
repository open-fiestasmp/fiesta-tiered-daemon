package transfer

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
)

func (m *Mover) CheckStaging(ctx context.Context) error {
	if m == nil || m.Tier2 == nil {
		return errors.New("Tier 2 store is required for staging checks")
	}
	checker, ok := m.Tier2.(interface{ CheckStaging(context.Context) error })
	if !ok {
		return errors.New("Tier 2 store cannot check interrupted staging")
	}
	return checker.CheckStaging(ctx)
}

// RecoverStagedOffline clears an unpublished transfer only after proving the
// local source still matches the durable manifest. An unavailable or changed
// remote object leaves the reservation in place for a later retry.
func (m *Mover) RecoverStagedOffline(ctx context.Context, root string, key index.Key) (err error) {
	if m == nil || m.Index == nil || m.Tier2 == nil || m.Offline == nil || !filepath.IsAbs(root) {
		return errors.New("staged recovery requires an index, store and offline guard")
	}
	unlock := m.lock(key)
	defer unlock()
	permit, err := m.Offline.AcquireOffline(ctx, root, key)
	if err != nil {
		return fmt.Errorf("acquire staged recovery guard: %w", err)
	}
	if permit == nil {
		return errors.New("staged recovery guard returned no permit")
	}
	defer func() { err = errors.Join(err, permit.Close()) }()
	region, err := m.Index.Get(key)
	if err != nil {
		return err
	}
	retiring, err := m.Index.HasRetirement(key)
	if err != nil {
		return err
	}
	if region.Tier != index.India || region.State != index.Active || region.RemoteReady || region.PendingReady || retiring || !validHash(region.SHA256) {
		return errors.New("staged recovery requires an unreferenced Tier 2 copy and active local source")
	}
	reservation, err := m.Index.GetReservation(reservationID(key))
	if err != nil {
		return err
	}
	files, err := m.Index.Manifest(key)
	if err != nil {
		return err
	}
	bytes, err := bundleBytes(files)
	if err != nil || reservation.Tier != index.USA || reservation.Bytes < bytes || bytes != region.RawBytes || index.BundleManifestHash(files) != region.SHA256 {
		return errors.New("staged recovery has an invalid reservation or durable manifest")
	}
	current, err := bundle.ScanRegion(ctx, root, key)
	if err != nil || !sameBundleFiles(current, files) {
		return errors.Join(errors.New("staged recovery source differs from the durable manifest"), err)
	}
	if err := m.Tier2.RemoveVerified(ctx, key, region.SHA256); err != nil && !errors.Is(err, objectstore.ErrObjectAbsent) {
		return fmt.Errorf("remove verified unpublished Tier 2 copy: %w", err)
	}
	return m.Index.ReleaseReservation(reservation.ID)
}

// RecoverOffline resolves an interrupted move before mounting the world.
// The caller must hold the daemon's exclusive startup lock and stop all other
// world writers. The offline guard also blocks the managed Paper and Chunky
// writers. No live eviction permit can substitute for this guard.
func (m *Mover) RecoverOffline(ctx context.Context, root string, key index.Key) (err error) {
	if m == nil || m.Index == nil || m.Tier2 == nil || m.Source == nil || m.Offline == nil || !filepath.IsAbs(root) {
		return errors.New("offline recovery requires an index, store, source and offline guard")
	}
	unlock := m.lock(key)
	defer unlock()
	permit, err := m.Offline.AcquireOffline(ctx, root, key)
	if err != nil {
		return fmt.Errorf("acquire offline recovery guard: %w", err)
	}
	if permit == nil {
		return errors.New("offline recovery guard returned no permit")
	}
	defer func() { err = errors.Join(err, permit.Close()) }()

	region, err := m.Index.Get(key)
	if err != nil {
		return err
	}
	if region.Tier != index.India || region.State != index.MigratingT2 || region.Pinned || region.RemoteReady || !validHash(region.SHA256) {
		return errors.New("offline recovery requires an unpinned interrupted Tier 2 move")
	}
	files, err := m.Index.Manifest(key)
	if err != nil {
		return err
	}
	bytes, err := bundleBytes(files)
	if err != nil || index.BundleManifestHash(files) != region.SHA256 || bytes != region.RawBytes {
		return errors.New("interrupted move has an invalid durable source manifest")
	}
	if !region.PendingReady {
		// No unlink was authorized. Keep the local copy and discard only a
		// verified staged copy, if one was written before the interruption.
		current, err := bundle.ScanRegion(ctx, root, key)
		if err != nil || !sameBundleFiles(current, files) {
			return errors.Join(errors.New("unready move source differs from the durable manifest"), err)
		}
		reservation, reservationErr := m.Index.GetReservation(reservationID(key))
		if reservationErr != nil && !errors.Is(reservationErr, index.ErrNotFound) {
			return reservationErr
		}
		if reservationErr == nil && reservation.Tier != index.USA {
			return errors.New("interrupted move reservation has the wrong tier")
		}
		// RemoveVerified checks the trusted bundle hash and can finish an
		// interrupted removal of a previously verified SFTP object.
		if err := m.Tier2.RemoveVerified(ctx, key, region.SHA256); err != nil && !errors.Is(err, objectstore.ErrObjectAbsent) {
			return fmt.Errorf("remove verified unready Tier 2 copy: %w", err)
		}
		if reservationErr == nil {
			if err := m.Index.ReleaseReservation(reservation.ID); err != nil {
				return err
			}
		}
		return m.Index.AbortMove(key, index.USA, m.now())
	}
	if region.PendingBytes != bytes || region.PendingStoredSHA256 != region.SHA256 {
		return errors.New("pending Tier 2 marker differs from the durable source manifest")
	}
	stored, err := m.Tier2.Verify(ctx, key, region.PendingStoredSHA256)
	if err != nil {
		return fmt.Errorf("verify authoritative Tier 2 copy: %w", err)
	}
	if !sameObjectFiles(stored, files) || stored.RawBytes != bytes {
		return errors.New("authoritative Tier 2 copy differs from the durable manifest")
	}
	if err := m.Source.RemoveIfUnchanged(ctx, root, key, files, true); err != nil {
		return fmt.Errorf("finish interrupted source removal: %w", err)
	}
	if err := m.Index.CommitMove(key, index.USA, m.now()); err != nil {
		return fmt.Errorf("commit recovered Tier 2 move: %w", err)
	}
	return nil
}
