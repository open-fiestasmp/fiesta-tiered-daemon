package transfer

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/eviction"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/localspace"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
)

var ErrNotIdle = errors.New("region did not pass the held eviction gate")

type Index interface {
	Tier2Limits() index.Tier2Limits
	Get(index.Key) (index.Region, error)
	HasRetirement(index.Key) (bool, error)
	Manifest(index.Key) ([]index.BundleFile, error)
	ReplaceManifest(index.Key, []index.BundleFile) error
	GetQuota(index.Tier) (index.Quota, error)
	GetReservation(string) (index.Reservation, error)
	TryReserve(index.Tier, string, int64, bool, time.Time) error
	ReleaseReservation(string) error
	BeginMove(index.Key, index.Tier, time.Time) error
	ReadyMoveIdle(index.Key, index.Tier, int64, string, string, string, time.Time, time.Time) error
	CommitMove(index.Key, index.Tier, time.Time) error
	AbortMove(index.Key, index.Tier, time.Time) error
}

type Tier2Store interface {
	Put(context.Context, string, index.Key) (objectstore.Manifest, error)
	Verify(context.Context, index.Key, string) (objectstore.Manifest, error)
	RemoveVerified(context.Context, index.Key, string) error
	HoldVerified(context.Context, localspace.Reference) (localspace.SourceLease, error)
}

func holdTier2(ctx context.Context, store Tier2Store, key index.Key, hash string) (io.Closer, error) {
	lease, err := store.HoldVerified(ctx, localspace.Reference{
		Source: "tier2", Dimension: key.Dimension, RegionX: key.RegionX, RegionZ: key.RegionZ, BundleSHA256: hash,
	})
	if err != nil {
		return nil, fmt.Errorf("hold verified Tier 2 source: %w", err)
	}
	if lease == nil {
		return nil, errors.New("Tier 2 store returned no source lease")
	}
	return lease, nil
}

type Guard interface {
	// Acquire must hold player-movement, Paper/FUSE-open, and Chunky writer
	// barriers until Permit.Close. It must fail if Chunky can still mutate the
	// candidate bundle while its final scan and source removal are in flight.
	Acquire(context.Context, index.Key, []string) (Permit, error)
}

type Permit interface {
	Snapshot(context.Context) (eviction.Evidence, error)
	Close() error
}

// SourceRemover must be idempotent. It may remove only files that match the
// supplied manifest. When allowMissing is true, absent expected files mean a
// previous interrupted removal; any changed or unexpected bundle member must
// still stop the operation. Implementations must sync directories before
// returning success.
type SourceRemover interface {
	RemoveIfUnchanged(context.Context, string, index.Key, []index.BundleFile, bool) error
}

type Mover struct {
	Index   Index
	Tier2   Tier2Store
	Guard   Guard
	Offline OfflineGuard
	Source  SourceRemover
	IdleTTL time.Duration
	// MaxBytes bounds source scans when positive.
	MaxBytes int64
	Now      func() time.Time
	locksMu  sync.Mutex
	locks    map[index.Key]*keyLock
}

type keyLock struct {
	mu   sync.Mutex
	refs int
}

type Result struct {
	State       index.State
	StoredBytes int64
	BundleHash  string
	Recovered   bool
}

// Move copies an active Tier 1 region bundle to Tier 2, then publishes the
// durable index marker before removing any Tier 1 file. Calling it again
// resumes an interrupted copy or removal. The supplied implementations must
// be isolated from production until the required adapters and deployment
// gates have been independently verified.
func (m *Mover) Move(ctx context.Context, dimensionRoot string, key index.Key) (Result, error) {
	if m.Index == nil || m.Tier2 == nil || m.Guard == nil || m.Source == nil || !filepath.IsAbs(dimensionRoot) {
		return Result{}, errors.New("index, Tier 2 store, held safety guard, source remover, and absolute dimension root are required")
	}
	if m.MaxBytes < 0 {
		return Result{}, errors.New("region bundle limit cannot be negative")
	}
	if key.Dimension != "overworld" && key.Dimension != "nether" && key.Dimension != "end" {
		return Result{}, errors.New("invalid region dimension")
	}
	unlock := m.lock(key)
	defer unlock()

	region, err := m.Index.Get(key)
	if err != nil {
		return Result{}, err
	}
	switch region.State {
	case index.Active:
		return m.moveActive(ctx, dimensionRoot, region)
	case index.MigratingT2:
		return m.resumeMove(ctx, dimensionRoot, region)
	case index.Warm:
		return Result{State: index.Warm, StoredBytes: region.StoredBytes, BundleHash: region.StoredSHA256}, nil
	default:
		return Result{}, fmt.Errorf("region is in state %s, not eligible for Tier 2 transfer", region.State)
	}
}

func (m *Mover) moveActive(ctx context.Context, root string, region index.Region) (Result, error) {
	if region.Tier != index.India || region.Pinned || region.RemoteReady || region.PendingReady {
		return Result{}, errors.New("region is not an unpinned active Tier 1 source")
	}
	key := region.Key
	retiring, err := m.Index.HasRetirement(key)
	if err != nil {
		return Result{}, err
	}
	if retiring {
		return Result{}, errors.New("previous Tier 2 copy is awaiting guarded retirement")
	}
	files, err := m.scanSource(ctx, root, key)
	if err != nil {
		return Result{}, err
	}
	bytes, err := bundleBytes(files)
	if err != nil {
		return Result{}, err
	}
	reservationID := reservationID(key)
	reservation, reservationErr := m.Index.GetReservation(reservationID)
	hasReservation := reservationErr == nil
	if reservationErr != nil && !errors.Is(reservationErr, index.ErrNotFound) {
		return Result{}, reservationErr
	}
	if hasReservation {
		if reservation.Tier != index.USA {
			return Result{}, errors.New("existing transfer reservation is for the wrong tier")
		}
		if !validHash(region.SHA256) {
			return Result{}, errors.New("existing transfer reservation has no trusted source hash")
		}
		oldObject, verifyErr := m.Tier2.Verify(ctx, key, region.SHA256)
		if verifyErr == nil {
			if !sameObjectFiles(oldObject, files) || reservation.Bytes < bytes {
				return Result{}, errors.New("existing Tier 2 copy or reservation differs from the current source; review before cleanup")
			}
		} else if !errors.Is(verifyErr, objectstore.ErrObjectAbsent) {
			return Result{}, fmt.Errorf("inspect existing Tier 2 copy: %w", verifyErr)
		} else if reservation.Bytes < bytes {
			if err := m.Index.ReleaseReservation(reservationID); err != nil {
				return Result{}, err
			}
			hasReservation = false
		}
	}
	if err := m.Index.ReplaceManifest(key, files); err != nil {
		return Result{}, err
	}
	region, err = m.Index.Get(key)
	if err != nil {
		return Result{}, err
	}
	if !validHash(region.SHA256) {
		return Result{}, errors.New("source bundle hash was not recorded in the index")
	}
	if !hasReservation {
		if err := m.Index.TryReserve(index.USA, reservationID, bytes, false, m.now()); err != nil {
			return Result{}, fmt.Errorf("reserve Tier 2 space: %w", err)
		}
		reservation, err = m.Index.GetReservation(reservationID)
		if err != nil {
			return Result{}, err
		}
	}
	if reservation.Bytes < bytes {
		return Result{}, errors.New("existing Tier 2 reservation is smaller than the scanned bundle")
	}
	if region.Tier != index.India || region.State != index.Active || region.Pinned || region.RemoteReady || region.PendingReady {
		return Result{}, errors.New("region is no longer an unpinned active Tier 1 source")
	}

	stored, err := m.Tier2.Put(ctx, root, key)
	if err != nil {
		return Result{}, fmt.Errorf("copy region bundle to Tier 2: %w", err)
	}
	verified, err := m.Tier2.Verify(ctx, key, region.SHA256)
	if err != nil {
		return Result{}, fmt.Errorf("verify Tier 2 bundle; reservation retained: %w", err)
	}
	if !sameObjectManifest(stored, verified) || !sameObjectFiles(verified, files) || stored.RawBytes != bytes {
		return Result{}, errors.New("Tier 2 copy does not match the stable Tier 1 bundle; reservation retained")
	}
	return m.finalize(ctx, root, region, files, verified, reservation, true)
}

func (m *Mover) resumeMove(ctx context.Context, root string, region index.Region) (Result, error) {
	key := region.Key
	files, err := m.Index.Manifest(key)
	if err != nil {
		return Result{}, err
	}
	if len(files) == 0 {
		return Result{}, errors.New("in-progress transfer has no durable bundle manifest")
	}
	if m.MaxBytes > 0 {
		size, err := bundleBytes(files)
		if err != nil {
			return Result{}, err
		}
		if size > m.MaxBytes {
			return Result{}, bundle.ErrRegionTooLarge
		}
	}
	if region.PendingReady {
		return m.resumeReady(ctx, root, region, files)
	}
	currentFiles, err := m.scanSource(ctx, root, key)
	if err != nil {
		return Result{}, fmt.Errorf("read Tier 1 source while resuming: %w", err)
	}
	if !sameBundleFiles(currentFiles, files) {
		return Result{}, errors.New("Tier 1 source differs from the durable transfer manifest")
	}
	bytes, err := bundleBytes(files)
	if err != nil {
		return Result{}, err
	}
	reservationID := reservationID(key)
	reservation, err := m.Index.GetReservation(reservationID)
	if errors.Is(err, index.ErrNotFound) {
		if err := m.Index.TryReserve(index.USA, reservationID, bytes, false, m.now()); err != nil {
			return Result{}, fmt.Errorf("reserve space while resuming transfer: %w", err)
		}
		reservation, err = m.Index.GetReservation(reservationID)
	}
	if err != nil {
		return Result{}, err
	}
	if reservation.Tier != index.USA {
		return Result{}, errors.New("in-progress transfer reservation is for the wrong tier")
	}
	if reservation.Bytes < bytes {
		return Result{}, errors.New("in-progress transfer reservation is smaller than its source bundle")
	}
	stored, err := m.Tier2.Verify(ctx, key, region.SHA256)
	if errors.Is(err, objectstore.ErrObjectAbsent) {
		stored, err = m.Tier2.Put(ctx, root, key)
		if err == nil {
			stored, err = m.Tier2.Verify(ctx, key, region.SHA256)
		}
	}
	if err != nil {
		return Result{}, fmt.Errorf("verify or finish Tier 2 copy while resuming: %w", err)
	}
	if !sameObjectFiles(stored, files) {
		return Result{}, errors.New("Tier 2 copy differs from the durable transfer manifest")
	}
	if stored.RawBytes != bytes || stored.BundleSHA256 != region.SHA256 {
		return Result{}, errors.New("Tier 2 copy differs from the durable transfer manifest")
	}
	return m.finalize(ctx, root, region, files, stored, reservation, false)
}

func (m *Mover) resumeReady(ctx context.Context, root string, region index.Region, files []index.BundleFile) (result Result, err error) {
	key := region.Key
	verified, err := m.Tier2.Verify(ctx, key, region.PendingStoredSHA256)
	if err != nil {
		return Result{}, fmt.Errorf("verified remote marker has no readable Tier 2 bundle: %w", err)
	}
	if !sameObjectFiles(verified, files) || verified.RawBytes != region.PendingBytes {
		return Result{}, errors.New("pending Tier 2 bundle differs from the durable index manifest")
	}
	lease, err := holdTier2(ctx, m.Tier2, key, region.PendingStoredSHA256)
	if err != nil {
		return Result{}, err
	}
	defer func() { err = errors.Join(err, lease.Close()) }()
	paths, err := absolutePaths(root, files)
	if err != nil {
		return Result{}, err
	}
	permit, err := m.Guard.Acquire(ctx, key, paths)
	if err != nil {
		return Result{}, fmt.Errorf("acquire recovery gate: %w", err)
	}
	if permit == nil {
		return Result{}, errors.New("recovery gate returned no permit")
	}
	defer func() { err = errors.Join(err, permit.Close()) }()
	evidence, err := permit.Snapshot(ctx)
	if err != nil {
		return Result{}, fmt.Errorf("collect recovery evidence: %w", err)
	}
	if err := verifyRemoteQuota(m.Tier2, evidence, m.now(), m.Index.Tier2Limits()); err != nil {
		return Result{}, err
	}
	current, err := m.Index.Get(key)
	if err != nil {
		return Result{}, err
	}
	evidence.Now = m.now()
	evidence.IdleTTL = m.idleTTL()
	decision := eviction.EvaluateReadyRemoval(key, paths, current.LastAccessed, evidence)
	if !decision.Eligible {
		return Result{}, fmt.Errorf("%w: %s", ErrNotIdle, strings.Join(decision.Reasons, "; "))
	}
	if err := m.Source.RemoveIfUnchanged(ctx, root, key, files, true); err != nil {
		return Result{}, fmt.Errorf("finish interrupted Tier 1 removal: %w", err)
	}
	if err := m.Index.CommitMove(key, index.USA, m.now()); err != nil {
		return Result{}, fmt.Errorf("commit recovered Tier 2 move: %w", err)
	}
	return Result{State: index.Warm, StoredBytes: verified.RawBytes, BundleHash: verified.BundleSHA256, Recovered: true}, nil
}

func (m *Mover) finalize(ctx context.Context, root string, region index.Region, expectedFiles []index.BundleFile, stored objectstore.Manifest, reservation index.Reservation, begin bool) (result Result, err error) {
	key := region.Key
	lease, err := holdTier2(ctx, m.Tier2, key, stored.BundleSHA256)
	if err != nil {
		return Result{}, err
	}
	defer func() { err = errors.Join(err, lease.Close()) }()
	paths, err := absolutePaths(root, expectedFiles)
	if err != nil {
		return Result{}, fmt.Errorf("prepare eviction paths; reservation retained: %w", err)
	}
	permit, err := m.Guard.Acquire(ctx, key, paths)
	if err != nil {
		return Result{}, fmt.Errorf("acquire final eviction gate; reservation retained: %w", err)
	}
	if permit == nil {
		return Result{}, errors.New("eviction gate returned no permit; reservation retained")
	}
	closed := false
	release := func() error {
		if closed {
			return nil
		}
		closed = true
		return permit.Close()
	}
	defer func() { err = errors.Join(err, release()) }()
	// Leave unpublished copies for offline recovery. Remote cleanup may block
	// while the player, Paper, FUSE and Chunky barriers are held.
	abandon := func(cause error) error {
		if closeErr := release(); closeErr != nil {
			return errors.Join(cause, fmt.Errorf("release eviction gate; reservation retained: %w", closeErr))
		}
		return fmt.Errorf("unpublished copy and reservation retained for offline recovery: %w", cause)
	}
	evidence, err := permit.Snapshot(ctx)
	if err != nil {
		if begin {
			return Result{}, abandon(fmt.Errorf("collect final eviction evidence: %w", err))
		}
		return Result{}, fmt.Errorf("collect final eviction evidence: %w", err)
	}
	currentFiles, err := m.scanSource(ctx, root, key)
	if err != nil {
		if begin {
			return Result{}, abandon(fmt.Errorf("rescan source under eviction gate: %w", err))
		}
		return Result{}, fmt.Errorf("rescan source under eviction gate: %w", err)
	}
	if !sameBundleFiles(currentFiles, expectedFiles) || !sameObjectFiles(stored, currentFiles) {
		cause := errors.New("Tier 1 bundle changed while Tier 2 was being staged")
		if begin {
			return Result{}, abandon(cause)
		}
		return Result{}, cause
	}
	latest, err := permit.Snapshot(ctx)
	if err != nil {
		if begin {
			return Result{}, abandon(fmt.Errorf("refresh Paper access history: %w", err))
		}
		return Result{}, fmt.Errorf("refresh Paper access history: %w", err)
	}
	// Keep the descriptor observation that preceded the source scan. The second
	// snapshot refreshes access history and can only add open handles.
	latest.FDScanAt = evidence.FDScanAt
	latest.FDScanVerified = latest.FDScanVerified && evidence.FDScanVerified
	latest.OpenFDPaths = append(latest.OpenFDPaths, evidence.OpenFDPaths...)
	evidence = latest
	if err := verifyRemoteQuota(m.Tier2, evidence, m.now(), m.Index.Tier2Limits()); err != nil {
		if begin {
			return Result{}, abandon(err)
		}
		return Result{}, err
	}
	current, err := m.Index.Get(key)
	if err != nil {
		return Result{}, err
	}
	expectedState := index.Active
	if !begin {
		expectedState = index.MigratingT2
	}
	if current.State != expectedState || current.Tier != index.India || current.Pinned || current.RemoteReady || current.PendingReady {
		return Result{}, errors.New("region state changed before Tier 2 marker publication")
	}
	now := m.now()
	quota, err := m.Index.GetQuota(index.USA)
	if err != nil {
		if begin {
			return Result{}, abandon(err)
		}
		return Result{}, err
	}
	if quota.ReservedBytes < reservation.Bytes {
		return Result{}, errors.New("Tier 2 reservation is absent from the shared quota index")
	}
	evidence.Now = now
	// The held OS proof covers the entire account and was collected after
	// staging. A pre-transfer index sample may have expired during a slow
	// upload. Keep the larger usage figure and all other reservations.
	evidence.QuotaMeasuredAt = evidence.OSQuota.MeasuredAt()
	evidence.QuotaVerified = fresh(now, evidence.QuotaMeasuredAt)
	evidence.Tier2UsedBytes = quota.UsedBytes
	if used := evidence.OSQuota.UsedBytes(); used > evidence.Tier2UsedBytes {
		evidence.Tier2UsedBytes = used
	}
	evidence.Tier2ReservedBytes = quota.ReservedBytes - reservation.Bytes
	evidence.ExternalBytes = quota.ExternalBytes
	if external := evidence.OSQuota.ExternalBytes(); external > evidence.ExternalBytes {
		evidence.ExternalBytes = external
	}
	evidence.Tier2HardLimit = quota.HardLimit
	evidence.Tier2HighWater = quota.HighWater
	evidence.ConfiguredTier2Limit = m.Index.Tier2Limits().Hard
	candidate := makeCandidate(key, current.LastAccessed, current.Pinned, currentFiles, paths, now)
	idleTTL := m.idleTTL()
	evidence.IdleTTL = idleTTL
	decision := eviction.Evaluate(candidate, evidence)
	if !decision.Eligible {
		cause := fmt.Errorf("%w: %s", ErrNotIdle, strings.Join(decision.Reasons, "; "))
		if begin {
			return Result{}, abandon(cause)
		}
		return Result{}, cause
	}
	if stored.RawBytes > reservation.Bytes || stored.BundleSHA256 != current.SHA256 {
		cause := errors.New("verified Tier 2 object does not match the reserved source manifest")
		if begin {
			return Result{}, abandon(cause)
		}
		return Result{}, cause
	}
	if begin {
		if err := m.Index.ReplaceManifest(key, currentFiles); err != nil {
			return Result{}, abandon(err)
		}
		if err := m.Index.BeginMove(key, index.USA, now); err != nil {
			return Result{}, abandon(err)
		}
	}
	if err := m.Index.ReadyMoveIdle(key, index.USA, stored.RawBytes, stored.BundleSHA256, stored.BundleSHA256, reservation.ID, current.LastAccessed, now.Add(-idleTTL)); err != nil {
		if begin {
			current, getErr := m.Index.Get(key)
			if getErr == nil && current.State == index.MigratingT2 && !current.PendingReady {
				if abortErr := m.Index.AbortMove(key, index.USA, m.now()); abortErr != nil {
					return Result{}, errors.Join(err, fmt.Errorf("roll back unready move: %w", abortErr))
				}
			}
			return Result{}, abandon(err)
		}
		return Result{}, err
	}
	if err := m.Source.RemoveIfUnchanged(ctx, root, key, currentFiles, false); err != nil {
		return Result{}, fmt.Errorf("Tier 2 is marked ready; Tier 1 source cleanup remains pending: %w", err)
	}
	if err := m.Index.CommitMove(key, index.USA, m.now()); err != nil {
		return Result{}, fmt.Errorf("Tier 1 source was removed; durable Tier 2 commit remains pending: %w", err)
	}
	return Result{State: index.Warm, StoredBytes: stored.RawBytes, BundleHash: stored.BundleSHA256, Recovered: !begin}, nil
}

func (m *Mover) idleTTL() time.Duration {
	if m.IdleTTL > 0 {
		return m.IdleTTL
	}
	return 4 * time.Hour
}

func (m *Mover) scanSource(ctx context.Context, root string, key index.Key) ([]index.BundleFile, error) {
	if m.MaxBytes > 0 {
		return bundle.ScanRegionBounded(ctx, root, key, m.MaxBytes)
	}
	return bundle.ScanRegion(ctx, root, key)
}

func makeCandidate(key index.Key, accessed time.Time, pinned bool, files []index.BundleFile, paths []string, scannedAt time.Time) eviction.Candidate {
	var size, header int64
	for _, file := range files {
		size += file.RawBytes
		if file.Component == "region" && file.Filename == fmt.Sprintf("r.%d.%d.mca", key.RegionX, key.RegionZ) {
			header = file.RawBytes
		}
	}
	return eviction.Candidate{
		Key:           key,
		Pinned:        pinned,
		LastAccessed:  accessed,
		BundleBytes:   size,
		BundlePaths:   paths,
		BundleScanAt:  scannedAt,
		BundleScanned: true,
		HeaderBytes:   header,
		HeaderValid:   header >= 8192,
	}
}

func absolutePaths(root string, files []index.BundleFile) ([]string, error) {
	paths := make([]string, 0, len(files))
	for _, file := range files {
		if filepath.Base(file.Filename) != file.Filename || (file.Component != "region" && file.Component != "entities" && file.Component != "poi") {
			return nil, errors.New("bundle manifest contains an unsafe path")
		}
		paths = append(paths, filepath.Join(root, file.Component, file.Filename))
	}
	sort.Strings(paths)
	return paths, nil
}

func bundleBytes(files []index.BundleFile) (int64, error) {
	var total int64
	for _, file := range files {
		if file.RawBytes <= 0 || total > int64(^uint64(0)>>1)-file.RawBytes {
			return 0, errors.New("invalid or overflowing region bundle size")
		}
		total += file.RawBytes
	}
	if total < 8192 {
		return 0, errors.New("region bundle is smaller than its terrain header")
	}
	return total, nil
}

func sameBundleFiles(left, right []index.BundleFile) bool {
	if len(left) != len(right) {
		return false
	}
	byName := make(map[string]index.BundleFile, len(left))
	for _, file := range left {
		byName[file.Component+"\x00"+file.Filename] = file
	}
	for _, file := range right {
		other, ok := byName[file.Component+"\x00"+file.Filename]
		if !ok || other.RawBytes != file.RawBytes || !strings.EqualFold(other.SHA256, file.SHA256) || other.Mode&0777 != file.Mode&0777 || !other.ModTime.Equal(file.ModTime) {
			return false
		}
	}
	return true
}

func sameObjectFiles(manifest objectstore.Manifest, files []index.BundleFile) bool {
	if len(manifest.Files) != len(files) {
		return false
	}
	byName := make(map[string]objectstore.File, len(manifest.Files))
	for _, file := range manifest.Files {
		byName[file.Component+"\x00"+file.Filename] = file
	}
	for _, file := range files {
		other, ok := byName[file.Component+"\x00"+file.Filename]
		if !ok || other.RawBytes != file.RawBytes || !strings.EqualFold(other.SHA256, file.SHA256) || other.Mode&0777 != file.Mode&0777 || !other.ModTime.Equal(file.ModTime) {
			return false
		}
	}
	return true
}

func sameObjectManifest(left, right objectstore.Manifest) bool {
	return left.Version == right.Version && left.Dimension == right.Dimension && left.RegionX == right.RegionX && left.RegionZ == right.RegionZ && left.RawBytes == right.RawBytes && strings.EqualFold(left.BundleSHA256, right.BundleSHA256) && sameObjectFiles(left, objectFiles(right))
}

func objectFiles(manifest objectstore.Manifest) []index.BundleFile {
	files := make([]index.BundleFile, 0, len(manifest.Files))
	for _, file := range manifest.Files {
		files = append(files, index.BundleFile{Component: file.Component, Filename: file.Filename, RawBytes: file.RawBytes, SHA256: file.SHA256, Mode: file.Mode, ModTime: file.ModTime})
	}
	return files
}

func reservationID(key index.Key) string {
	value := fmt.Sprintf("%s\x00%d\x00%d", key.Dimension, key.RegionX, key.RegionZ)
	hash := sha256.Sum256([]byte(value))
	return "tier2-" + hex.EncodeToString(hash[:16])
}

func validHash(value string) bool {
	if len(value) != 64 {
		return false
	}
	for _, char := range value {
		if !('0' <= char && char <= '9') && !('a' <= char && char <= 'f') && !('A' <= char && char <= 'F') {
			return false
		}
	}
	return true
}

func fresh(now, observed time.Time) bool {
	return !now.IsZero() && !observed.IsZero() && !observed.After(now) && now.Sub(observed) <= index.ExternalUsageFreshness
}

func (m *Mover) now() time.Time {
	if m.Now != nil {
		return m.Now()
	}
	return time.Now()
}

func (m *Mover) lock(key index.Key) func() {
	m.locksMu.Lock()
	if m.locks == nil {
		m.locks = make(map[index.Key]*keyLock)
	}
	lock := m.locks[key]
	if lock == nil {
		lock = &keyLock{}
		m.locks[key] = lock
	}
	lock.refs++
	m.locksMu.Unlock()
	lock.mu.Lock()
	return func() {
		lock.mu.Unlock()
		m.locksMu.Lock()
		lock.refs--
		if lock.refs == 0 {
			delete(m.locks, key)
		}
		m.locksMu.Unlock()
	}
}
