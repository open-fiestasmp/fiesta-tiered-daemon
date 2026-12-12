package transfer

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/tier3archive"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/tier3remote"
)

func TestTier3MovePublishesColdMarkerBeforeRemovingWarmBundle(t *testing.T) {
	f := newTier3MoveFixture(t)
	result, err := f.mover.Move(context.Background(), f.key)
	if err != nil {
		t.Fatal(err)
	}
	if result.State != index.Cold || result.Recovered || result.BundleHash != f.bundleHash {
		t.Fatalf("Tier 3 result = %#v", result)
	}
	region, err := f.db.Get(f.key)
	if err != nil || region.Tier != index.Drive || region.State != index.Cold || !region.RemoteReady || region.PendingReady {
		t.Fatalf("cold index row = %#v, err=%v", region, err)
	}
	if _, err := f.warm.Verify(context.Background(), f.key, f.bundleHash); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Tier 2 object remains: %v", err)
	}
	warmQuota, err := f.db.GetQuota(index.USA)
	if err != nil || warmQuota.UsedBytes != 0 {
		t.Fatalf("Tier 2 quota after archive = %#v, err=%v", warmQuota, err)
	}
	coldQuota, err := f.db.GetQuota(index.Drive)
	if err != nil || coldQuota.UsedBytes != f.cold.size || coldQuota.ReservedBytes != 0 {
		t.Fatalf("Tier 3 quota after archive = %#v, err=%v", coldQuota, err)
	}
}

func TestTier3MoveResumesInterruptedWarmCleanupBeforeStartupMount(t *testing.T) {
	f := newTier3MoveFixture(t)
	f.warmSource.failRemove = true
	if _, err := f.mover.Move(context.Background(), f.key); err == nil {
		t.Fatal("Tier 3 move succeeded despite a Tier 2 cleanup interruption")
	}
	region, err := f.db.Get(f.key)
	if err != nil || region.State != index.MigratingT3 || !region.PendingReady {
		t.Fatalf("interrupted Tier 3 row = %#v, err=%v", region, err)
	}
	reconciler := &StartupReconciler{
		Index:   f.db,
		Mover:   &Mover{},
		Archive: f.mover,
		Roots:   map[string]string{"overworld": f.root},
	}
	if err := reconciler.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	region, err = f.db.Get(f.key)
	if err != nil || region.State != index.Cold || region.Tier != index.Drive || region.PendingReady {
		t.Fatalf("startup-recovered row = %#v, err=%v", region, err)
	}
}

func TestTier3QuotaDenialAbortsNewMoveWithoutRemovingWarmSource(t *testing.T) {
	f := newTier3MoveFixture(t)
	f.cold.otherBytes = index.Tier3HardLimit
	if _, err := f.mover.Move(context.Background(), f.key); !errors.Is(err, index.ErrHardLimit) {
		t.Fatalf("Tier 3 move error = %v, want hard-limit denial", err)
	}
	region, err := f.db.Get(f.key)
	if err != nil || region.State != index.Warm || region.Tier != index.USA || !region.RemoteReady || region.PendingReady {
		t.Fatalf("quota-denied move changed warm row: %#v, err=%v", region, err)
	}
	if _, err := f.warm.Verify(context.Background(), f.key, f.bundleHash); err != nil {
		t.Fatalf("quota-denied move removed warm source: %v", err)
	}
}

func TestTier3AmbiguousUploadKeepsWarmSourceAndRetryCompletesOnce(t *testing.T) {
	f := newTier3MoveFixture(t)
	f.cold.failAfterPut = true
	if _, err := f.mover.Move(context.Background(), f.key); err == nil {
		t.Fatal("ambiguous upload unexpectedly succeeded")
	}
	region, err := f.db.Get(f.key)
	if err != nil || region.State != index.MigratingT3 || region.PendingReady {
		t.Fatalf("ambiguous upload row = %#v, err=%v", region, err)
	}
	if _, err := f.warm.Verify(context.Background(), f.key, f.bundleHash); err != nil {
		t.Fatalf("ambiguous upload removed warm source: %v", err)
	}
	reservation, err := f.db.GetReservation(tier3ReservationID(f.key))
	if err != nil || reservation.Bytes != f.cold.size {
		t.Fatalf("ambiguous upload reservation = %#v, err=%v", reservation, err)
	}
	f.cold.failAfterPut = false
	result, err := f.mover.Move(context.Background(), f.key)
	if err != nil || result.State != index.Cold {
		t.Fatalf("retry after ambiguous upload = %#v, err=%v", result, err)
	}
	if len(f.cold.objects) != 1 {
		t.Fatalf("retry created %d cold objects, want one", len(f.cold.objects))
	}
	if _, err := f.warm.Verify(context.Background(), f.key, f.bundleHash); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("warm source remains after verified retry: %v", err)
	}
}

func TestTier3MoveCleansInvalidArchiveAndKeepsWarmSource(t *testing.T) {
	f := newTier3MoveFixture(t)
	f.mover.Packer = invalidTier3Packer{}
	if _, err := f.mover.Move(context.Background(), f.key); err == nil {
		t.Fatal("Tier 3 move accepted invalid archive metadata")
	}
	region, err := f.db.Get(f.key)
	if err != nil || region.State != index.Warm || region.Tier != index.USA || !region.RemoteReady {
		t.Fatalf("invalid archive changed warm row: %#v, err=%v", region, err)
	}
	if _, err := f.warm.Verify(context.Background(), f.key, f.bundleHash); err != nil {
		t.Fatalf("invalid archive removed warm source: %v", err)
	}
	entries, err := os.ReadDir(f.mover.StagingRoot)
	if err != nil || len(entries) != 0 {
		t.Fatalf("invalid archive staging cleanup left entries: %v, err=%v", entries, err)
	}
}

type tier3MoveFixture struct {
	root       string
	key        index.Key
	bundleHash string
	db         *index.Store
	warm       *objectstore.Store
	warmSource *flakyTier2Source
	cold       *fakeColdStore
	mover      *Tier3Mover
}

func newTier3MoveFixture(t *testing.T) *tier3MoveFixture {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Millisecond)
	key := index.Key{Dimension: "overworld", RegionX: -1, RegionZ: 3}
	root := filepath.Join(t.TempDir(), "source")
	files := []string{
		filepath.Join(root, "region", "r.-1.3.mca"),
		filepath.Join(root, "entities", "r.-1.3.mca"),
		filepath.Join(root, "poi", "r.-1.3.mca"),
	}
	for _, filename := range files {
		if err := os.MkdirAll(filepath.Dir(filename), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filename, tier3TestRegion(), 0600); err != nil {
			t.Fatal(err)
		}
		component := filepath.Base(filepath.Dir(filename))
		if err := os.WriteFile(filepath.Join(filepath.Dir(filename), "c.-1.96.mcc"), []byte(component+" external chunk"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	manifestFiles, err := bundle.ScanRegion(context.Background(), root, key)
	if err != nil {
		t.Fatal(err)
	}
	var rawBytes int64
	for _, file := range manifestFiles {
		rawBytes += file.RawBytes
	}
	bundleHash := index.BundleManifestHash(manifestFiles)
	warm, err := objectstore.New(filepath.Join(t.TempDir(), "warm"))
	if err != nil {
		t.Fatal(err)
	}
	warmManifest, err := warm.Put(context.Background(), root, key)
	if err != nil {
		t.Fatal(err)
	}
	if warmManifest.BundleSHA256 != bundleHash {
		t.Fatal("fixture warm bundle hash does not match source scan")
	}
	db, err := index.OpenWithOptions(filepath.Join(t.TempDir(), "index", "region_index.db"), index.Options{Tier3Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close test index: %v", err)
		}
	})
	accessed := now.Add(-7 * 24 * time.Hour)
	region := index.Region{
		Key:          key,
		Filename:     "r.-1.3.mca",
		Tier:         index.India,
		State:        index.Active,
		RawBytes:     rawBytes,
		StoredBytes:  rawBytes,
		SHA256:       bundleHash,
		StoredSHA256: bundleHash,
		LastAccessed: accessed,
		LastModified: accessed,
		TierChanged:  accessed,
	}
	if err := db.InsertLocal(region); err != nil {
		t.Fatal(err)
	}
	if err := db.ConfigureQuota(index.USA, index.Tier2HardLimit, index.Tier2HighWater, 0); err != nil {
		t.Fatal(err)
	}
	if err := db.ReconcileExternalUsage(index.USA, 0, now); err != nil {
		t.Fatal(err)
	}
	if err := db.BeginMove(key, index.USA, now); err != nil {
		t.Fatal(err)
	}
	if err := db.TryReserve(index.USA, "fixture-tier2", rawBytes, false, now); err != nil {
		t.Fatal(err)
	}
	if err := db.ReadyMoveIdle(key, index.USA, rawBytes, bundleHash, bundleHash, "fixture-tier2", accessed, now); err != nil {
		t.Fatal(err)
	}
	if err := db.CommitMove(key, index.USA, now); err != nil {
		t.Fatal(err)
	}
	if err := db.ConfigureQuota(index.Drive, index.Tier3HardLimit, index.Tier3HardLimit, 0); err != nil {
		t.Fatal(err)
	}
	if err := db.ReconcileTierUsage(index.Drive, 0, 0, now); err != nil {
		t.Fatal(err)
	}
	source := &flakyTier2Source{Tier2ArchiveSource: warm}
	cold := &fakeColdStore{}
	staging := filepath.Join(t.TempDir(), "staging")
	if err := os.Mkdir(staging, 0700); err != nil {
		t.Fatal(err)
	}
	mover := &Tier3Mover{
		Index:       db,
		Tier2:       source,
		Tier3:       cold,
		Packer:      fakeTier3Packer{},
		StagingRoot: staging,
		ZstdBinary:  "/usr/bin/zstd",
		MinIdle:     6 * 24 * time.Hour,
		Now:         func() time.Time { return time.Now().UTC() },
	}
	return &tier3MoveFixture{root: root, key: key, bundleHash: bundleHash, db: db, warm: warm, warmSource: source, cold: cold, mover: mover}
}

type flakyTier2Source struct {
	Tier2ArchiveSource
	failRemove bool
}

func (s *flakyTier2Source) RemoveVerified(ctx context.Context, key index.Key, hash string) error {
	if s.failRemove {
		s.failRemove = false
		return errors.New("simulated SFTP interruption")
	}
	return s.Tier2ArchiveSource.RemoveVerified(ctx, key, hash)
}

type fakeTier3Packer struct{}

func (fakeTier3Packer) Pack(_ context.Context, source, staging, _ string, key index.Key) (tier3archive.Archive, error) {
	files, err := bundle.ScanRegion(context.Background(), source, key)
	if err != nil {
		return tier3archive.Archive{}, err
	}
	var rawBytes int64
	archiveFiles := make([]objectstore.File, 0, len(files))
	for _, file := range files {
		rawBytes += file.RawBytes
		archiveFiles = append(archiveFiles, objectstore.File{Component: file.Component, Filename: file.Filename, RawBytes: file.RawBytes, SHA256: file.SHA256, Mode: file.Mode, ModTime: file.ModTime})
	}
	bundleHash := index.BundleManifestHash(files)
	manifest := objectstore.Manifest{Version: 1, Dimension: key.Dimension, RegionX: key.RegionX, RegionZ: key.RegionZ, RawBytes: rawBytes, BundleSHA256: bundleHash, Files: archiveFiles}
	name := filepath.Join(staging, "fake-region.tar.zst")
	data := []byte("fixture archive")
	if err := os.WriteFile(name, data, 0600); err != nil {
		return tier3archive.Archive{}, err
	}
	hash := sha256.Sum256(data)
	return tier3archive.Archive{Path: name, Manifest: manifest, CompressedSize: int64(len(data)), CompressedHash: hex.EncodeToString(hash[:])}, nil
}

type invalidTier3Packer struct{}

func (invalidTier3Packer) Pack(ctx context.Context, source, staging, zstd string, key index.Key) (tier3archive.Archive, error) {
	archive, err := (fakeTier3Packer{}).Pack(ctx, source, staging, zstd, key)
	if err == nil {
		archive.Manifest.BundleSHA256 = ""
	}
	return archive, err
}

type fakeColdStore struct {
	objects      map[index.Key]tier3remote.Reference
	size         int64
	otherBytes   int64
	failAfterPut bool
}

func (s *fakeColdStore) MeasureUsage(context.Context) (tier3remote.Usage, error) {
	var prefix int64
	for _, ref := range s.objects {
		prefix += ref.ArchiveBytes
	}
	return tier3remote.Usage{
		PrefixBytes: prefix, AccountBytes: prefix + s.otherBytes, AccountQuotaBytes: index.Tier3HardLimit,
		OtherBytes: s.otherBytes, MeasuredAt: time.Now(),
	}, nil
}

func (s *fakeColdStore) Put(_ context.Context, key index.Key, archive tier3archive.Archive) (tier3remote.Reference, error) {
	if s.objects == nil {
		s.objects = make(map[index.Key]tier3remote.Reference)
	}
	ref := tier3remote.Reference{Key: key, BundleSHA256: archive.Manifest.BundleSHA256, ArchiveSHA256: archive.CompressedHash, ArchiveBytes: archive.CompressedSize}
	s.objects[key] = ref
	s.size = archive.CompressedSize
	if s.failAfterPut {
		return tier3remote.Reference{}, errors.New("simulated upload response loss")
	}
	return ref, nil
}

func (s *fakeColdStore) Verify(_ context.Context, key index.Key, bundleHash, archiveHash string, size int64) error {
	ref, ok := s.objects[key]
	if !ok || ref.BundleSHA256 != bundleHash || ref.ArchiveSHA256 != archiveHash || ref.ArchiveBytes != size {
		return errors.New("cold archive does not match expected reference")
	}
	return nil
}

func tier3TestRegion() []byte {
	data := make([]byte, 3*4096)
	const slot = 31
	data[slot*4+2] = 2
	data[slot*4+3] = 1
	binary.BigEndian.PutUint32(data[2*4096:2*4096+4], 1)
	data[2*4096+4] = 0x82
	return data
}
