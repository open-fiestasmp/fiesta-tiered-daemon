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

type uploadStageRecovery interface {
	UploadStages(context.Context) ([]objectstore.UploadStage, error)
	DiscardUploadStage(context.Context, objectstore.UploadStage, string) error
}

// RecoverUploadsOffline runs under the startup owner and writer barriers.
// Unidentified or changed stages are left untouched for manual review.
func (m *Mover) RecoverUploadsOffline(ctx context.Context, roots map[string]string) error {
	if m == nil || m.Index == nil || m.Tier2 == nil {
		return errors.New("upload recovery requires an index and store")
	}
	store, ok := m.Tier2.(uploadStageRecovery)
	if !ok {
		return m.CheckStaging(ctx)
	}
	stages, err := store.UploadStages(ctx)
	if err != nil {
		return err
	}
	for _, stage := range stages {
		if m.Offline == nil {
			return errors.New("upload recovery requires an offline guard")
		}
		key := stage.Key
		if stage.Empty {
			key = index.Key{Dimension: "overworld"}
		}
		root, ok := roots[key.Dimension]
		if !ok || !filepath.IsAbs(root) {
			return errors.New("upload recovery requires an absolute dimension root")
		}
		if err := m.recoverUploadStage(ctx, store, stage, root, key); err != nil {
			return fmt.Errorf("recover Tier 2 upload stage: %w", err)
		}
	}
	return m.CheckStaging(ctx)
}

func (m *Mover) recoverUploadStage(ctx context.Context, store uploadStageRecovery, stage objectstore.UploadStage, root string, key index.Key) (err error) {
	unlock := m.lock(key)
	defer unlock()
	permit, err := m.Offline.AcquireOffline(ctx, root, key)
	if err != nil {
		return fmt.Errorf("acquire upload recovery guard: %w", err)
	}
	if permit == nil {
		return errors.New("upload recovery guard returned no permit")
	}
	defer func() { err = errors.Join(err, permit.Close()) }()
	if !stage.Empty {
		region, err := m.Index.Get(key)
		if err != nil {
			return err
		}
		retiring, err := m.Index.HasRetirement(key)
		if err != nil {
			return err
		}
		active := region.State == index.Active || region.State == index.MigratingT2
		if region.Tier != index.India || !active || region.Pinned || region.RemoteReady ||
			region.PendingReady || retiring || !validHash(stage.BundleSHA256) || region.SHA256 != stage.BundleSHA256 {
			return errors.New("upload stage is not an unready local source")
		}
		reservation, err := m.Index.GetReservation(reservationID(key))
		if err != nil {
			return err
		}
		files, err := m.Index.Manifest(key)
		if err != nil {
			return err
		}
		size, err := bundleBytes(files)
		if err != nil || reservation.Tier != index.USA || reservation.Bytes < size ||
			size != region.RawBytes || index.BundleManifestHash(files) != stage.BundleSHA256 {
			return errors.New("upload stage has an invalid reservation or durable manifest")
		}
		current, err := bundle.ScanRegion(ctx, root, key)
		if err != nil || !sameBundleFiles(current, files) {
			return errors.Join(errors.New("upload stage source differs from the durable manifest"), err)
		}
	}
	return store.DiscardUploadStage(ctx, stage, root)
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
	lease, err := holdTier2(ctx, m.Tier2, key, region.PendingStoredSHA256)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, lease.Close()) }()
	if err := m.Source.RemoveIfUnchanged(ctx, root, key, files, true); err != nil {
		return fmt.Errorf("finish interrupted source removal: %w", err)
	}
	if err := m.Index.CommitMove(key, index.USA, m.now()); err != nil {
		return fmt.Errorf("commit recovered Tier 2 move: %w", err)
	}
	return nil
}
