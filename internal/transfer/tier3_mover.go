package transfer

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/tier3archive"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/tier3remote"
)

type Tier3MoveIndex interface {
	Get(index.Key) (index.Region, error)
	BeginMove(index.Key, index.Tier, time.Time) error
	TryReserve(index.Tier, string, int64, bool, time.Time) error
	GetReservation(string) (index.Reservation, error)
	ReleaseReservation(string) error
	ReconcileTierUsage(index.Tier, int64, int64, time.Time) error
	ReadyMoveExternal(index.Key, int64, string, string, string, int64, int64, time.Time) error
	CommitMove(index.Key, index.Tier, time.Time) error
	AbortMove(index.Key, index.Tier, time.Time) error
}

type Tier2ArchiveSource interface {
	Fetch(context.Context, index.Key, string, string) (objectstore.Prepared, error)
	RemoveVerified(context.Context, index.Key, string) error
}

type Tier3ArchiveTarget interface {
	MeasureUsage(context.Context) (tier3remote.Usage, error)
	Put(context.Context, index.Key, tier3archive.Archive) (tier3remote.Reference, error)
	Verify(context.Context, index.Key, string, string, int64) error
}

type Tier3Packer interface {
	Pack(context.Context, string, string, string, index.Key) (tier3archive.Archive, error)
}

type ZstdPacker struct{}

func (ZstdPacker) Pack(ctx context.Context, source, staging, zstd string, key index.Key) (tier3archive.Archive, error) {
	return tier3archive.Pack(ctx, source, staging, zstd, key)
}

// Tier3Mover moves an idle Tier 2 bundle to cold storage. It keeps Tier 2
// authoritative until the verified cold object and quota settlement are
// durable in the index.
type Tier3Mover struct {
	Index       Tier3MoveIndex
	Tier2       Tier2ArchiveSource
	Tier3       Tier3ArchiveTarget
	Packer      Tier3Packer
	StagingRoot string
	ZstdBinary  string
	MinIdle     time.Duration
	Now         func() time.Time

	locksMu sync.Mutex
	locks   map[index.Key]*keyLock
}

func (m *Tier3Mover) Move(ctx context.Context, key index.Key) (Result, error) {
	if m.Index == nil || m.Tier2 == nil || m.Tier3 == nil || !filepath.IsAbs(m.StagingRoot) || !filepath.IsAbs(m.ZstdBinary) {
		return Result{}, errors.New("index, both archive tiers, and absolute staging and zstd paths are required")
	}
	if key.Dimension != "overworld" && key.Dimension != "nether" && key.Dimension != "end" {
		return Result{}, errors.New("invalid region dimension")
	}
	unlock := m.lock(key)
	defer unlock()

	now := m.now()
	region, err := m.Index.Get(key)
	if err != nil {
		return Result{}, err
	}
	beganHere := false
	switch region.State {
	case index.Warm:
		if region.Tier != index.USA || region.Pinned || !region.RemoteReady || region.PendingReady || region.PendingBytes != 0 {
			return Result{}, errors.New("region is not an unpinned, verified Tier 2 source")
		}
		idle := m.MinIdle
		if idle <= 0 {
			idle = 6 * 24 * time.Hour
		}
		if region.LastAccessed.IsZero() || region.LastAccessed.After(now.Add(-idle)) {
			return Result{}, errors.New("Tier 2 region has not been idle for the archive interval")
		}
		if _, err := m.measureAndReconcile(ctx); err != nil {
			return Result{}, fmt.Errorf("preflight Tier 3 quota: %w", err)
		}
		if err := m.Index.BeginMove(key, index.Drive, now); err != nil {
			return Result{}, err
		}
		beganHere = true
		region, err = m.Index.Get(key)
		if err != nil {
			return Result{}, err
		}
	case index.MigratingT3:
		if region.Tier != index.USA || !region.RemoteReady || region.Pinned {
			return Result{}, errors.New("in-flight Tier 3 move has no verified Tier 2 source")
		}
	default:
		return Result{}, fmt.Errorf("region is in state %s, not eligible for Tier 3 archive", region.State)
	}

	if region.PendingReady {
		return m.finishReady(ctx, region, true)
	}
	result, remoteAttempted, err := m.archive(ctx, region)
	if err != nil && beganHere && !remoteAttempted {
		reservationID := tier3ReservationID(key)
		if _, reservationErr := m.Index.GetReservation(reservationID); reservationErr == nil {
			err = errors.Join(err, m.Index.ReleaseReservation(reservationID))
		} else if !errors.Is(reservationErr, index.ErrNotFound) {
			err = errors.Join(err, reservationErr)
		}
		err = errors.Join(err, m.Index.AbortMove(key, index.Drive, m.now()))
	}
	return result, err
}

func (m *Tier3Mover) archive(ctx context.Context, region index.Region) (Result, bool, error) {
	key := region.Key
	reservationID := tier3ReservationID(key)
	prepared, err := m.Tier2.Fetch(ctx, key, m.StagingRoot, region.SHA256)
	if err != nil {
		return Result{}, false, fmt.Errorf("fetch verified Tier 2 source: %w", err)
	}
	if !privateDirectoryChild(m.StagingRoot, prepared.Path) {
		return Result{}, false, errors.New("Tier 2 fetch returned an unsafe staging directory")
	}
	if prepared.Path == "" || prepared.Manifest.BundleSHA256 != region.SHA256 || prepared.Manifest.Dimension != key.Dimension || prepared.Manifest.RegionX != key.RegionX || prepared.Manifest.RegionZ != key.RegionZ {
		cleanupErr := prepared.Cleanup()
		return Result{}, false, errors.Join(errors.New("Tier 2 fetch returned a bundle that differs from the trusted index"), cleanupErr)
	}
	archive, err := m.packer().Pack(ctx, prepared.Path, m.StagingRoot, m.ZstdBinary, key)
	cleanupPreparedErr := prepared.Cleanup()
	if err != nil || cleanupPreparedErr != nil {
		if privateRegularFileChild(m.StagingRoot, archive.Path) {
			cleanupPreparedErr = errors.Join(cleanupPreparedErr, os.Remove(archive.Path))
		}
		var packErr error
		if err != nil {
			packErr = fmt.Errorf("pack Tier 3 region archive: %w", err)
		}
		return Result{}, false, errors.Join(packErr, cleanupPreparedErr)
	}
	if !privateRegularFileChild(m.StagingRoot, archive.Path) || archive.Manifest.BundleSHA256 != region.SHA256 || archive.CompressedSize <= 0 || archive.CompressedHash == "" {
		archiveErr := errors.New("Tier 3 packer returned invalid or mismatched archive metadata")
		if privateRegularFileChild(m.StagingRoot, archive.Path) {
			archiveErr = errors.Join(archiveErr, os.Remove(archive.Path))
		}
		return Result{}, false, archiveErr
	}

	usage, err := m.measureAndReconcile(ctx)
	if err != nil {
		return Result{}, false, errors.Join(fmt.Errorf("refresh Tier 3 quota before upload: %w", err), os.Remove(archive.Path))
	}
	reservation, err := m.Index.GetReservation(reservationID)
	if errors.Is(err, index.ErrNotFound) {
		err = m.Index.TryReserve(index.Drive, reservationID, archive.CompressedSize, false, m.now())
		if err == nil {
			reservation, err = m.Index.GetReservation(reservationID)
		}
	}
	if err != nil {
		return Result{}, false, errors.Join(fmt.Errorf("reserve Tier 3 quota using %d bytes: %w", usage.PrefixBytes, err), os.Remove(archive.Path))
	}
	if reservation.Tier != index.Drive || reservation.Bytes < archive.CompressedSize {
		return Result{}, false, errors.Join(errors.New("existing Tier 3 reservation is smaller than the archive"), os.Remove(archive.Path))
	}

	ref, err := m.Tier3.Put(ctx, key, archive)
	remoteAttempted := true
	archiveCleanupErr := os.Remove(archive.Path)
	if err != nil || archiveCleanupErr != nil {
		var uploadErr error
		if err != nil {
			uploadErr = fmt.Errorf("upload Tier 3 archive: %w", err)
		}
		return Result{}, remoteAttempted, errors.Join(uploadErr, archiveCleanupErr)
	}
	if ref.Key != key || ref.BundleSHA256 != region.SHA256 || ref.ArchiveSHA256 != archive.CompressedHash || ref.ArchiveBytes != archive.CompressedSize {
		return Result{}, remoteAttempted, errors.New("Tier 3 store returned a reference that differs from the packed archive")
	}
	if err := m.Tier3.Verify(ctx, key, ref.BundleSHA256, ref.ArchiveSHA256, ref.ArchiveBytes); err != nil {
		return Result{}, remoteAttempted, fmt.Errorf("verify published Tier 3 archive: %w", err)
	}
	usage, err = m.measureAndReconcile(ctx)
	if err != nil {
		return Result{}, remoteAttempted, fmt.Errorf("refresh Tier 3 quota after upload: %w", err)
	}
	if err := m.Index.ReadyMoveExternal(key, ref.ArchiveBytes, ref.BundleSHA256, ref.ArchiveSHA256, reservation.ID, usage.PrefixBytes, usage.OtherBytes, usage.MeasuredAt); err != nil {
		return Result{}, remoteAttempted, fmt.Errorf("publish verified Tier 3 marker: %w", err)
	}
	ready, err := m.Index.Get(key)
	if err != nil {
		return Result{}, remoteAttempted, err
	}
	result, err := m.finishReady(ctx, ready, false)
	return result, remoteAttempted, err
}

func (m *Tier3Mover) finishReady(ctx context.Context, region index.Region, recovered bool) (Result, error) {
	if region.State != index.MigratingT3 || region.Tier != index.USA || !region.RemoteReady || !region.PendingReady || region.PendingBytes <= 0 {
		return Result{}, errors.New("Tier 3 ready marker is incomplete")
	}
	if err := m.Tier3.Verify(ctx, region.Key, region.SHA256, region.PendingStoredSHA256, region.PendingBytes); err != nil {
		return Result{}, fmt.Errorf("verify ready Tier 3 archive: %w", err)
	}
	if err := m.Tier2.RemoveVerified(ctx, region.Key, region.SHA256); err != nil {
		return Result{}, fmt.Errorf("Tier 3 is ready; resumable Tier 2 cleanup remains pending: %w", err)
	}
	if err := m.Index.CommitMove(region.Key, index.Drive, m.now()); err != nil {
		return Result{}, fmt.Errorf("Tier 2 source is removed; durable Tier 3 commit remains pending: %w", err)
	}
	return Result{State: index.Cold, StoredBytes: region.PendingBytes, BundleHash: region.SHA256, Recovered: recovered}, nil
}

func (m *Tier3Mover) measureAndReconcile(ctx context.Context) (tier3remote.Usage, error) {
	usage, err := m.Tier3.MeasureUsage(ctx)
	if err != nil {
		return tier3remote.Usage{}, err
	}
	now := m.now()
	if usage.MeasuredAt.IsZero() || usage.MeasuredAt.After(now.Add(time.Second)) || now.Sub(usage.MeasuredAt) > index.ExternalUsageFreshness ||
		usage.PrefixBytes < 0 || usage.OtherBytes < 0 || usage.AccountQuotaBytes < index.Tier3HardLimit ||
		usage.PrefixBytes > usage.AccountBytes || usage.OtherBytes != usage.AccountBytes-usage.PrefixBytes {
		return tier3remote.Usage{}, errors.New("Tier 3 quota measurement is stale or internally inconsistent")
	}
	if err := m.Index.ReconcileTierUsage(index.Drive, usage.PrefixBytes, usage.OtherBytes, usage.MeasuredAt); err != nil {
		return tier3remote.Usage{}, err
	}
	return usage, nil
}

func (m *Tier3Mover) packer() Tier3Packer {
	if m.Packer != nil {
		return m.Packer
	}
	return ZstdPacker{}
}

func (m *Tier3Mover) now() time.Time {
	if m.Now != nil {
		return m.Now()
	}
	return time.Now()
}

func (m *Tier3Mover) lock(key index.Key) func() {
	m.locksMu.Lock()
	if m.locks == nil {
		m.locks = make(map[index.Key]*keyLock)
	}
	entry := m.locks[key]
	if entry == nil {
		entry = &keyLock{}
		m.locks[key] = entry
	}
	entry.refs++
	m.locksMu.Unlock()
	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		m.locksMu.Lock()
		entry.refs--
		if entry.refs == 0 {
			delete(m.locks, key)
		}
		m.locksMu.Unlock()
	}
}

func tier3ReservationID(key index.Key) string {
	return fmt.Sprintf("tier3:%s:%d:%d", key.Dimension, key.RegionX, key.RegionZ)
}

func privateDirectoryChild(root, name string) bool {
	if !filepath.IsAbs(root) || !filepath.IsAbs(name) || filepath.Clean(filepath.Dir(name)) != filepath.Clean(root) || filepath.Clean(name) == filepath.Clean(root) {
		return false
	}
	info, err := os.Lstat(name)
	return err == nil && info.IsDir() && info.Mode()&os.ModeSymlink == 0 && info.Mode().Perm()&0077 == 0
}

func privateRegularFileChild(root, name string) bool {
	if !filepath.IsAbs(root) || !filepath.IsAbs(name) || filepath.Clean(filepath.Dir(name)) != filepath.Clean(root) || filepath.Clean(name) == filepath.Clean(root) {
		return false
	}
	info, err := os.Lstat(name)
	return err == nil && info.Mode().IsRegular() && info.Mode()&os.ModeSymlink == 0 && info.Mode().Perm()&0077 == 0
}
