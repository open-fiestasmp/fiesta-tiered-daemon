package index

import (
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"
)

const testHash = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

func openTestStore(t *testing.T) *Store {
	return openTestStoreWithOptions(t, Options{})
}

func openTestStoreWithOptions(t *testing.T, options Options) *Store {
	t.Helper()
	store, err := OpenWithOptions(filepath.Join(t.TempDir(), "state", "region_index.db"), options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("close index: %v", err)
		}
	})
	return store
}

func TestTier2LimitRequiresExplicitPolicyAndMatchingIndex(t *testing.T) {
	for _, limit := range []int64{-1, 1, Tier2HardLimit + 1, 79_999_999_999, 100_000_000_001} {
		if _, err := Tier2LimitsFor(limit); err == nil {
			t.Fatalf("accepted limit %d", limit)
		}
	}
	for _, limit := range []int64{0, Tier2HardLimit, 80_000_000_000, 100_000_000_000} {
		limits, err := Tier2LimitsFor(limit)
		if err != nil || (limit >= 80_000_000_000 && (limits.Hard != limit || limits.High != limit-5_000_000_000)) ||
			(limit < 80_000_000_000 && (limits.Hard != Tier2HardLimit || limits.High != Tier2HighWater)) {
			t.Fatalf("limit %d: %+v, %v", limit, limits, err)
		}
	}
	path := filepath.Join(t.TempDir(), "index.db")
	limits, _ := Tier2LimitsFor(80_000_000_000)
	store, err := OpenWithOptions(path, Options{Tier2LimitBytes: limits.Hard})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.ConfigureQuota(USA, Tier2HardLimit, Tier2HighWater, 0); err == nil {
		t.Fatal("accepted a different policy")
	}
	if err := store.ConfigureQuota(USA, limits.Hard, limits.High, 0); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	if err := store.ReconcileExternalUsage(USA, 0, now); err != nil {
		t.Fatal(err)
	}
	if err := store.TryReserve(USA, "within", limits.High, false, now); err != nil {
		t.Fatal(err)
	}
	if err := store.TryReserve(USA, "over", 1, false, now); !errors.Is(err, ErrHighWater) {
		t.Fatalf("over high-water: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if wrong, err := Open(path); err == nil {
		wrong.Close()
		t.Fatal("opened an index under the wrong policy")
	}
	store, err = OpenWithOptions(path, Options{Tier2LimitBytes: limits.Hard})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if quota, err := store.GetQuota(USA); err != nil || quota.ReservedBytes != limits.High {
		t.Fatalf("quota after reopen: %+v, %v", quota, err)
	}
}

func testRegion(x, z int64, bytes int64) Region {
	now := time.Unix(1_800_000_000, 0)
	return Region{
		Key:          Key{Dimension: "overworld", RegionX: x, RegionZ: z},
		Filename:     "r." + itoa(x) + "." + itoa(z) + ".mca",
		Tier:         India,
		State:        Active,
		RawBytes:     bytes,
		StoredBytes:  bytes,
		SHA256:       testHash,
		LastAccessed: now,
		LastModified: now,
		TierChanged:  now,
	}
}

func itoa(value int64) string {
	return strconv.FormatInt(value, 10)
}

func TestIndexUsesWALAndRoundTripsRegion(t *testing.T) {
	store := openTestStore(t)
	var mode string
	if err := store.db.QueryRow(`PRAGMA journal_mode`).Scan(&mode); err != nil {
		t.Fatal(err)
	}
	if mode != "wal" {
		t.Fatalf("journal mode = %q, want wal", mode)
	}
	want := testRegion(-3, 8, 8192)
	if err := store.InsertLocal(want); err != nil {
		t.Fatal(err)
	}
	got, err := store.Get(want.Key)
	if err != nil {
		t.Fatal(err)
	}
	if got.Key != want.Key || got.Filename != want.Filename || got.Tier != want.Tier || got.State != want.State ||
		got.Pinned != want.Pinned || got.RawBytes != want.RawBytes || got.StoredBytes != want.StoredBytes ||
		got.SHA256 != want.SHA256 || got.StoredSHA256 != want.SHA256 || !got.LastAccessed.Equal(want.LastAccessed) ||
		got.RemoteReady || got.PendingReady || got.PendingBytes != 0 || got.PendingStoredSHA256 != "" ||
		!got.LastModified.Equal(want.LastModified) || !got.TierChanged.Equal(want.TierChanged) {
		t.Fatalf("round trip mismatch:\n got: %#v\nwant: %#v", got, want)
	}
}

func TestInFlightMovesListsOnlyUnresolvedRowsInOrder(t *testing.T) {
	store := openTestStore(t)
	now := time.Now().UTC().Truncate(time.Second)
	regions := []Region{testRegion(2, 0, 8192), testRegion(0, 0, 8192), testRegion(1, 0, 8192)}
	for _, region := range regions {
		if err := store.InsertLocal(region); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.ConfigureQuota(USA, Tier2HardLimit, Tier2HighWater, 0); err != nil {
		t.Fatal(err)
	}
	if err := store.BeginMove(regions[1].Key, USA, now); err != nil {
		t.Fatal(err)
	}
	if err := store.BeginMove(regions[2].Key, USA, now); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileExternalUsage(USA, 0, now); err != nil {
		t.Fatal(err)
	}
	if err := store.TryReserve(USA, "pending-ready", 8192, false, now); err != nil {
		t.Fatal(err)
	}
	if err := store.ReadyMove(regions[2].Key, USA, 8192, testHash, testHash, "pending-ready"); err != nil {
		t.Fatal(err)
	}
	got, err := store.InFlightMoves()
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Key != regions[1].Key || got[1].Key != regions[2].Key || !got[1].PendingReady {
		t.Fatalf("in-flight rows = %#v", got)
	}
}

func TestBundleManifestKeepsTerrainEntitiesAndOversizedChunksTogether(t *testing.T) {
	store := openTestStore(t)
	region := testRegion(-1, -1, 8192)
	if err := store.InsertLocal(region); err != nil {
		t.Fatal(err)
	}
	files := []BundleFile{
		{Component: "region", Filename: "r.-1.-1.mca", RawBytes: 8192, SHA256: testHash, Mode: 0644, ModTime: region.LastModified},
		{Component: "entities", Filename: "r.-1.-1.mca", RawBytes: 8192, SHA256: "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff", Mode: 0600, ModTime: region.LastModified.Add(time.Second)},
		{Component: "region", Filename: "c.-1.-32.mcc", RawBytes: 4096, SHA256: testHash, Mode: 0644, ModTime: region.LastModified},
		{Component: "entities", Filename: "c.-1.-32.mcc", RawBytes: 4096, SHA256: testHash, Mode: 0644, ModTime: region.LastModified},
		{Component: "poi", Filename: "c.-1.-32.mcc", RawBytes: 4096, SHA256: testHash, Mode: 0644, ModTime: region.LastModified},
	}
	if err := store.ReplaceManifest(region.Key, files); err != nil {
		t.Fatal(err)
	}
	got, err := store.Get(region.Key)
	if err != nil {
		t.Fatal(err)
	}
	if got.RawBytes != 28672 || got.SHA256 != BundleManifestHash(files) || got.StoredSHA256 != BundleManifestHash(files) {
		t.Fatalf("bundle aggregate = %#v", got)
	}
	manifest, err := store.Manifest(region.Key)
	if err != nil {
		t.Fatal(err)
	}
	if len(manifest) != len(files) {
		t.Fatalf("manifest length = %d, want %d", len(manifest), len(files))
	}
	if err := store.ReplaceManifest(region.Key, files[1:]); err == nil {
		t.Fatal("manifest without terrain file was accepted")
	}
	aliased := append([]BundleFile(nil), files...)
	aliased[1].Filename = "r.-01.-1.mca"
	if err := store.ReplaceManifest(region.Key, aliased); err == nil {
		t.Fatal("non-canonical region filename was accepted")
	}
	manifest, err = store.Manifest(region.Key)
	if err != nil || len(manifest) != len(files) {
		t.Fatalf("invalid replacement changed manifest: length=%d err=%v", len(manifest), err)
	}
	if _, _, ok, err := store.FindBundleFile(region.Key, "region", "c.-1.-32.mcc"); err != nil || !ok {
		t.Fatalf("external chunk lookup ok=%v err=%v", ok, err)
	}

	if err := store.ConfigureQuota(USA, Tier2HardLimit, Tier2HighWater, 0); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	if err := store.BeginMove(region.Key, USA, now); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileExternalUsage(USA, 0, now); err != nil {
		t.Fatal(err)
	}
	if err := store.TryReserve(USA, "bundle", 28672, false, now); err != nil {
		t.Fatal(err)
	}
	if err := store.ReadyMove(region.Key, USA, 28672, got.SHA256, testHash, "bundle"); err != nil {
		t.Fatal(err)
	}
	if err := store.CommitMove(region.Key, USA, now); err != nil {
		t.Fatal(err)
	}
	remote, err := store.RemoteFiles("overworld", "region")
	if err != nil {
		t.Fatal(err)
	}
	if len(remote) != 2 {
		t.Fatalf("remote region component files = %d, want terrain and sidecar", len(remote))
	}
	remote, err = store.RemoteFiles("overworld", "entities")
	if err != nil {
		t.Fatal(err)
	}
	if len(remote) != 2 || remote[0].Region.Tier != USA {
		t.Fatalf("remote entities = %#v", remote)
	}
	remote, err = store.RemoteFiles("overworld", "poi")
	if err != nil {
		t.Fatal(err)
	}
	if len(remote) != 1 || remote[0].File.Filename != "c.-1.-32.mcc" {
		t.Fatalf("remote poi = %#v", remote)
	}
}

func TestEvictionCandidatesExcludePinnedSmallAndRecentRegions(t *testing.T) {
	store := openTestStore(t)
	base := time.Unix(1_800_000_000, 0)
	regions := []Region{
		testRegion(0, 0, 9000),
		testRegion(1, 0, 12000),
		testRegion(2, 0, 8191),
	}
	regions[1].Pinned = true
	regions[2].LastAccessed = base.Add(-time.Hour)
	for _, region := range regions {
		region.LastAccessed = base.Add(-2 * time.Hour)
		if err := store.InsertLocal(region); err != nil {
			t.Fatal(err)
		}
	}
	recent := testRegion(3, 0, 15000)
	recent.LastAccessed = base.Add(-time.Minute)
	if err := store.InsertLocal(recent); err != nil {
		t.Fatal(err)
	}
	candidates, err := store.EvictionCandidates(base.Add(-time.Hour), 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(candidates) != 1 || candidates[0].RegionX != 0 {
		t.Fatalf("candidates = %#v, want only region 0", candidates)
	}
	unknownAccess := testRegion(5, 0, 16000)
	unknownAccess.LastAccessed = time.Time{}
	if err := store.InsertLocal(unknownAccess); err != nil {
		t.Fatal(err)
	}
	candidates, err = store.EvictionCandidates(base.Add(time.Hour), 10)
	if err != nil {
		t.Fatal(err)
	}
	for _, candidate := range candidates {
		if candidate.RegionX == 5 {
			t.Fatal("region with unknown access time was selected for eviction")
		}
	}
}

func TestBoundedCandidatesExcludePendingAndRetiringCopies(t *testing.T) {
	store := openTestStore(t)
	now := time.Now()
	for i := int64(0); i < 5; i++ {
		region := testRegion(i, 0, 8192+i*1000)
		region.LastAccessed = now.Add(-time.Hour)
		if err := store.InsertLocal(region); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.db.Exec(`UPDATE regions SET pending_ready=1 WHERE region_x=1`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.Exec(`INSERT INTO remote_retirements VALUES('overworld',2,0,2,8192,?,?)`, testHash, unix(now)); err != nil {
		t.Fatal(err)
	}
	rows, err := store.BoundedEvictionCandidates(now, 10, 11000)
	if err != nil || len(rows) != 1 || rows[0].RegionX != 0 {
		t.Fatalf("bounded candidates: %#v %v", rows, err)
	}
	if _, err := store.BoundedEvictionCandidates(now, 1, 8191); err == nil {
		t.Fatal("accepted invalid byte bound")
	}
}

func TestGetRetirementReturnsOnlyTheRequestedRegion(t *testing.T) {
	store := openTestStore(t)
	now := time.Now().UTC()
	for x := int64(1); x <= 2; x++ {
		_, err := store.db.Exec(`INSERT INTO remote_retirements VALUES('overworld',?,0,2,8192,?,?)`, x, testHash, unix(now))
		if err != nil {
			t.Fatal(err)
		}
	}
	key := Key{Dimension: "overworld", RegionX: 2}
	record, err := store.GetRetirement(key)
	if err != nil || record.Key != key || record.Tier != USA || record.StoredBytes != 8192 ||
		record.StoredSHA256 != testHash || !record.CreatedAt.Equal(now) {
		t.Fatalf("retirement = %+v, %v", record, err)
	}
	if _, err := store.GetRetirement(Key{Dimension: "overworld", RegionX: 3}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing retirement = %v", err)
	}
	if _, err := store.GetRetirement(Key{Dimension: "invalid"}); err == nil {
		t.Fatal("accepted invalid dimension")
	}
}

func TestNextRetirementCandidateFiltersAndRotates(t *testing.T) {
	store := openTestStore(t)
	now := time.Now().UTC()
	for x := int64(0); x < 7; x++ {
		region := testRegion(x, 0, 8192)
		region.LastAccessed = now.Add(-2 * time.Hour)
		if err := store.InsertLocal(region); err != nil {
			t.Fatal(err)
		}
		if _, err := store.db.Exec(`INSERT INTO remote_retirements VALUES('overworld',?,0,2,8192,?,?)`, x, testHash, unix(now)); err != nil {
			t.Fatal(err)
		}
	}
	for _, statement := range []string{
		`UPDATE regions SET pinned=1 WHERE region_x=1`,
		`UPDATE regions SET pending_ready=1 WHERE region_x=2`,
		`UPDATE regions SET last_accessed=9000000000000000000 WHERE region_x=3`,
		`UPDATE remote_retirements SET stored_bytes=16384 WHERE region_x=4`,
		`UPDATE remote_retirements SET stored_sha256=printf('%064d',1) WHERE region_x=5`,
	} {
		if _, err := store.db.Exec(statement); err != nil {
			t.Fatal(err)
		}
	}
	cutoff := now.Add(-time.Hour)
	first, err := store.NextRetirementCandidate(cutoff, 8192, Key{})
	if err != nil || first.RegionX != 0 {
		t.Fatalf("first: %+v, %v", first, err)
	}
	last, err := store.NextRetirementCandidate(cutoff, 8192, first.Key)
	if err != nil || last.RegionX != 6 {
		t.Fatalf("last: %+v, %v", last, err)
	}
	if _, err := store.NextRetirementCandidate(cutoff, 8192, last.Key); !errors.Is(err, ErrNotFound) {
		t.Fatalf("end of candidates: %v", err)
	}
	if _, err := store.NextRetirementCandidate(time.Time{}, 8192, Key{}); err == nil {
		t.Fatal("accepted missing cutoff")
	}
}

func TestTierTransitionsAreConditionalAndPreserveHash(t *testing.T) {
	store := openTestStore(t)
	region := testRegion(4, -2, 16384)
	if err := store.InsertLocal(region); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1_800_000_100, 0)
	if err := store.ConfigureQuota(USA, Tier2HardLimit, Tier2HighWater, 0); err != nil {
		t.Fatal(err)
	}
	if err := store.BeginMove(region.Key, USA, now); err != nil {
		t.Fatal(err)
	}
	if err := store.BeginMove(region.Key, USA, now); !errors.Is(err, ErrConflict) {
		t.Fatalf("second begin move error = %v, want conflict", err)
	}
	accessedAt := now.Add(time.Second)
	if err := store.SetLastAccessed(region.Key, accessedAt); err != nil {
		t.Fatal(err)
	}
	accessed, err := store.Get(region.Key)
	if err != nil || !accessed.LastAccessed.Equal(accessedAt) {
		t.Fatalf("pre-ready Tier 1 access time = %v, err=%v", accessed.LastAccessed, err)
	}
	if err := store.CommitMove(region.Key, USA, now); !errors.Is(err, ErrConflict) {
		t.Fatalf("commit before verified destination error = %v, want conflict", err)
	}
	if err := store.ReconcileExternalUsage(USA, 0, now); err != nil {
		t.Fatal(err)
	}
	if err := store.TryReserve(USA, "tier2-region", 9000, false, now); err != nil {
		t.Fatal(err)
	}
	if err := store.ReadyMove(region.Key, USA, 9000, testHash, testHash, "tier2-region"); err != nil {
		t.Fatal(err)
	}
	intermediate, err := store.Get(region.Key)
	if err != nil {
		t.Fatal(err)
	}
	if intermediate.Tier != India || intermediate.State != MigratingT2 || intermediate.RemoteReady || !intermediate.PendingReady || intermediate.StoredBytes != region.StoredBytes || intermediate.PendingBytes != 9000 {
		t.Fatalf("pre-unlink record = %#v", intermediate)
	}
	if err := store.CommitMove(region.Key, USA, now); err != nil {
		t.Fatal(err)
	}
	intermediate, err = store.Get(region.Key)
	if err != nil {
		t.Fatal(err)
	}
	if intermediate.Tier != USA || intermediate.State != Warm || !intermediate.RemoteReady || intermediate.PendingReady || intermediate.PendingBytes != 0 {
		t.Fatalf("committed move state = %#v", intermediate)
	}
	if got, err := store.TierUsage(USA); err != nil || got != 9000 {
		t.Fatalf("USA usage = %d, err=%v, want 9000", got, err)
	}
	if err := store.SetPinned(region.Key, true); !errors.Is(err, ErrConflict) {
		t.Fatalf("pinning an offloaded region error = %v, want conflict until recalled", err)
	}
	if err := store.BeginRecall(region.Key, now); err != nil {
		t.Fatal(err)
	}
	if err := store.CommitRecall(region.Key, 16384, testHash, now); err != nil {
		t.Fatal(err)
	}
	if err := store.SetPinned(region.Key, true); err != nil {
		t.Fatal(err)
	}
	got, err := store.Get(region.Key)
	if err != nil {
		t.Fatal(err)
	}
	if got.Tier != India || got.State != Active || !got.Pinned || got.RemoteReady || got.StoredBytes != 16384 {
		t.Fatalf("recall result = %#v", got)
	}
}

func TestColdArchiveTracksCompressedHashAndRecallRestoresRawHash(t *testing.T) {
	store := openTestStoreWithOptions(t, Options{Tier3Enabled: true})
	region := testRegion(-8, 2, 32768)
	if err := store.InsertLocal(region); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1_800_000_100, 0)
	if err := store.ConfigureQuota(USA, Tier2HardLimit, Tier2HighWater, 0); err != nil {
		t.Fatal(err)
	}
	if err := store.BeginMove(region.Key, USA, now); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileExternalUsage(USA, 0, now); err != nil {
		t.Fatal(err)
	}
	if err := store.TryReserve(USA, "tier2-region", 32768, false, now); err != nil {
		t.Fatal(err)
	}
	if err := store.ReadyMove(region.Key, USA, 32768, testHash, testHash, "tier2-region"); err != nil {
		t.Fatal(err)
	}
	if err := store.CommitMove(region.Key, USA, now); err != nil {
		t.Fatal(err)
	}
	if err := store.ConfigureQuota(Drive, Tier3HardLimit, Tier3HardLimit, 0); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileExternalUsage(Drive, 0, now); err != nil {
		t.Fatal(err)
	}
	if err := store.BeginMove(region.Key, Drive, now); err != nil {
		t.Fatal(err)
	}
	compressedHash := "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
	if err := store.TryReserve(Drive, "tier3-region", 12000, false, now); err != nil {
		t.Fatal(err)
	}
	if err := store.ReadyMove(region.Key, Drive, 12000, testHash, compressedHash, "tier3-region"); err != nil {
		t.Fatal(err)
	}
	if err := store.CommitMove(region.Key, Drive, now); err != nil {
		t.Fatal(err)
	}
	got, err := store.Get(region.Key)
	if err != nil {
		t.Fatal(err)
	}
	if got.Tier != Drive || got.State != Cold || got.SHA256 != testHash || got.StoredSHA256 != compressedHash {
		t.Fatalf("cold record = %#v", got)
	}
	if err := store.BeginRecall(region.Key, now); err != nil {
		t.Fatal(err)
	}
	if err := store.CommitRecall(region.Key, 32768, testHash, now); err != nil {
		t.Fatal(err)
	}
	got, err = store.Get(region.Key)
	if err != nil {
		t.Fatal(err)
	}
	if got.Tier != India || got.State != Active || got.SHA256 != testHash || got.StoredSHA256 != testHash {
		t.Fatalf("recalled record = %#v", got)
	}
}

func TestTier3IsDisabledByDefault(t *testing.T) {
	store := openTestStore(t)
	region := testRegion(2, 2, 8192)
	if err := store.InsertLocal(region); err != nil {
		t.Fatal(err)
	}
	if err := store.ConfigureQuota(USA, Tier2HardLimit, Tier2HighWater, 0); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	if err := store.BeginMove(region.Key, USA, now); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileExternalUsage(USA, 0, now); err != nil {
		t.Fatal(err)
	}
	if err := store.TryReserve(USA, "tier2", 8192, false, now); err != nil {
		t.Fatal(err)
	}
	if err := store.ReadyMove(region.Key, USA, 8192, testHash, testHash, "tier2"); err != nil {
		t.Fatal(err)
	}
	if err := store.CommitMove(region.Key, USA, now); err != nil {
		t.Fatal(err)
	}
	if err := store.BeginMove(region.Key, Drive, now); !errors.Is(err, ErrTier3Disabled) {
		t.Fatalf("Tier 3 move error = %v, want disabled", err)
	}
	if err := store.TryReserve(Drive, "tier3", 1, false, now); !errors.Is(err, ErrTier3Disabled) {
		t.Fatalf("Tier 3 reservation error = %v, want disabled", err)
	}
}

func TestFailedTransferCanBeRolledBackWithoutChangingTier(t *testing.T) {
	store := openTestStore(t)
	region := testRegion(1, 1, 8192)
	if err := store.InsertLocal(region); err != nil {
		t.Fatal(err)
	}
	if err := store.ConfigureQuota(USA, Tier2HardLimit, Tier2HighWater, 0); err != nil {
		t.Fatal(err)
	}
	if err := store.BeginMove(region.Key, USA, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := store.AbortMove(region.Key, USA, time.Now()); err != nil {
		t.Fatal(err)
	}
	got, err := store.Get(region.Key)
	if err != nil {
		t.Fatal(err)
	}
	if got.Tier != India || got.State != Active {
		t.Fatalf("abort result = tier %d state %s", got.Tier, got.State)
	}
}

func TestReadyTransferRollbackRequiresReadySpecificPathAndReleasesQuota(t *testing.T) {
	store := openTestStore(t)
	region := testRegion(7, -3, 8192)
	if err := store.InsertLocal(region); err != nil {
		t.Fatal(err)
	}
	if err := store.ConfigureQuota(USA, Tier2HardLimit, Tier2HighWater, 0); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	if err := store.BeginMove(region.Key, USA, now); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileExternalUsage(USA, 0, now); err != nil {
		t.Fatal(err)
	}
	if err := store.TryReserve(USA, "ready-rollback", 8192, false, now); err != nil {
		t.Fatal(err)
	}
	if err := store.ReadyMove(region.Key, USA, 8192, testHash, testHash, "ready-rollback"); err != nil {
		t.Fatal(err)
	}
	if err := store.AbortMove(region.Key, USA, now); !errors.Is(err, ErrConflict) {
		t.Fatalf("ordinary abort error = %v, want conflict while destination is marked ready", err)
	}
	quota, err := store.GetQuota(USA)
	if err != nil || quota.UsedBytes != 8192 {
		t.Fatalf("ready destination quota = %#v, err=%v", quota, err)
	}
	// The transfer caller has removed the remote object before this rollback.
	if err := store.AbortReadyMove(region.Key, USA, now); err != nil {
		t.Fatal(err)
	}
	quota, err = store.GetQuota(USA)
	if err != nil || quota.UsedBytes != 0 || quota.ReservedBytes != 0 {
		t.Fatalf("rolled-back destination quota = %#v, err=%v", quota, err)
	}
	got, err := store.Get(region.Key)
	if err != nil || got.Tier != India || got.State != Active || got.PendingReady || got.PendingBytes != 0 {
		t.Fatalf("ready move rollback = %#v, err=%v", got, err)
	}
}

func TestInvalidHashAndFilenameAreRejected(t *testing.T) {
	store := openTestStore(t)
	region := testRegion(0, 0, 8192)
	region.Filename = "../r.0.0.mca"
	if err := store.InsertLocal(region); err == nil {
		t.Fatal("unsafe filename accepted")
	}
	region = testRegion(0, 0, 8192)
	region.SHA256 = "not-a-hash"
	if err := store.InsertLocal(region); err == nil {
		t.Fatal("invalid hash accepted")
	}
}

func TestQuotaReservationsEnforceHighWaterAndHardLimit(t *testing.T) {
	store := openTestStore(t)
	if err := store.ConfigureQuota(India, 1000, 800, 700); err != nil {
		t.Fatal(err)
	}
	if err := store.TryReserve(India, "warm-transfer-1", 100, false, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := store.TryReserve(India, "warm-transfer-2", 1, false, time.Now()); !errors.Is(err, ErrHighWater) {
		t.Fatalf("reserve above high water error = %v, want ErrHighWater", err)
	}
	if err := store.TryReserve(India, "urgent-recall", 200, true, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := store.TryReserve(India, "over-hard-cap", 1, true, time.Now()); !errors.Is(err, ErrHardLimit) {
		t.Fatalf("reserve above hard limit error = %v, want ErrHardLimit", err)
	}
	if err := store.CommitReservation("warm-transfer-1", 90); err != nil {
		t.Fatal(err)
	}
	if err := store.ReleaseReservation("urgent-recall"); err != nil {
		t.Fatal(err)
	}
	quota, err := store.GetQuota(India)
	if err != nil {
		t.Fatal(err)
	}
	if quota.UsedBytes != 790 || quota.ReservedBytes != 0 {
		t.Fatalf("quota after commit/release = %#v", quota)
	}
	if err := store.ReleaseUsage(India, 790); err != nil {
		t.Fatal(err)
	}
	quota, err = store.GetQuota(India)
	if err != nil {
		t.Fatal(err)
	}
	if quota.UsedBytes != 0 {
		t.Fatalf("quota after verified unlink = %#v", quota)
	}
}

func TestQuotaReconcileRecordsOverCapUsageAndBlocksGrowth(t *testing.T) {
	store := openTestStore(t)
	if err := store.ConfigureQuota(India, 1000, 800, 0); err != nil {
		t.Fatal(err)
	}
	quota, err := store.ReconcileUsage(India, 1001)
	if !errors.Is(err, ErrHardLimit) || quota.UsedBytes != 1001 {
		t.Fatalf("over-cap reconciliation = %#v, %v", quota, err)
	}
	if err := store.TryReserve(India, "blocked-growth", 1, true, time.Now()); !errors.Is(err, ErrHardLimit) {
		t.Fatalf("over-cap reserve error = %v, want ErrHardLimit", err)
	}
}

func TestTier2QuotaCannotBeRaisedAboveConfiguredCeiling(t *testing.T) {
	store := openTestStore(t)
	if err := store.ConfigureQuota(USA, Tier2HardLimit, Tier2HighWater, 0); err != nil {
		t.Fatal(err)
	}
	if err := store.ConfigureQuota(USA, Tier2HardLimit+1, Tier2HighWater, 0); err == nil {
		t.Fatal("Tier 2 quota above the hard ceiling was accepted")
	}
	if err := store.ConfigureQuota(USA, Tier2HardLimit, Tier2HighWater-1, 0); err == nil {
		t.Fatal("unexpected Tier 2 high-water mark was accepted")
	}
}

func TestTier2RejectsLegacyQuotaBeforeReservingOrCommitting(t *testing.T) {
	store := openTestStore(t)
	now := time.Now()
	if err := store.ConfigureQuota(USA, Tier2HardLimit, Tier2HighWater, 0); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileExternalUsage(USA, 0, now); err != nil {
		t.Fatal(err)
	}
	if err := store.TryReserve(USA, "existing", 1024, false, now); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.Exec(`UPDATE tier_quota SET hard_limit=80000000000,high_water=75000000000 WHERE tier=?`, int(USA)); err != nil {
		t.Fatal(err)
	}
	if err := store.TryReserve(USA, "legacy", 1, false, now); err == nil {
		t.Fatal("legacy quota accepted a new reservation")
	}
	if err := store.CommitReservation("existing", 1024); err == nil {
		t.Fatal("legacy quota accepted a reservation commit")
	}
	if _, err := store.GetReservation("existing"); err != nil {
		t.Fatalf("failed commit lost reservation: %v", err)
	}
}

func TestTier2ReservationsIncludeFreshGitStagingUsage(t *testing.T) {
	store := openTestStore(t)
	now := time.Now()
	if err := store.ConfigureQuota(USA, Tier2HardLimit, Tier2HighWater, 24_000_000_000); err != nil {
		t.Fatal(err)
	}
	if err := store.TryReserve(USA, "without-staging-sample", 1, false, now); !errors.Is(err, ErrExternalUsageStale) {
		t.Fatalf("reservation without staging sample = %v, want ErrExternalUsageStale", err)
	}
	if err := store.ReconcileExternalUsage(USA, 3_000_000_000, now); err != nil {
		t.Fatal(err)
	}
	if err := store.TryReserve(USA, "at-high-water", 1_000_000_000, false, now); err != nil {
		t.Fatalf("reservation at high water = %v", err)
	}
	if err := store.TryReserve(USA, "over-high-water", 1, false, now); !errors.Is(err, ErrHighWater) {
		t.Fatalf("reservation above high water = %v, want ErrHighWater", err)
	}
	if err := store.TryReserve(USA, "over-hard-limit", 2_000_000_001, true, now); !errors.Is(err, ErrHardLimit) {
		t.Fatalf("critical reservation above hard limit = %v, want ErrHardLimit", err)
	}
	quota, err := store.GetQuota(USA)
	if err != nil {
		t.Fatal(err)
	}
	if quota.ExternalBytes != 3_000_000_000 || !quota.ExternalMeasuredAt.Equal(now) {
		t.Fatalf("external usage snapshot = %#v", quota)
	}
}

func TestTier2ReservationsRejectStaleGitStagingUsage(t *testing.T) {
	store := openTestStore(t)
	if err := store.ConfigureQuota(USA, Tier2HardLimit, Tier2HighWater, 0); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	if err := store.ReconcileExternalUsage(USA, 0, now.Add(-ExternalUsageFreshness-time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := store.TryReserve(USA, "stale-staging-sample", 1, false, now); !errors.Is(err, ErrExternalUsageStale) {
		t.Fatalf("reservation with stale staging sample = %v, want ErrExternalUsageStale", err)
	}
}

func TestTier3ReservationRequiresFreshDriveUsage(t *testing.T) {
	store := openTestStoreWithOptions(t, Options{Tier3Enabled: true})
	now := time.Now()
	if err := store.ConfigureQuota(Drive, Tier3HardLimit, Tier3HardLimit, 0); err != nil {
		t.Fatal(err)
	}
	if err := store.TryReserve(Drive, "stale-drive-sample", 1, false, now); !errors.Is(err, ErrExternalUsageStale) {
		t.Fatalf("reservation without Drive usage sample = %v, want ErrExternalUsageStale", err)
	}
	if err := store.ReconcileTierUsage(Drive, 0, 17, now); err != nil {
		t.Fatal(err)
	}
	if err := store.TryReserve(Drive, "fresh-drive-sample", 1, false, now); err != nil {
		t.Fatalf("reservation with fresh Drive usage sample: %v", err)
	}
	if err := store.TryReserve(Drive, "stale-drive-sample", 1, false, now.Add(ExternalUsageFreshness+time.Second)); !errors.Is(err, ErrExternalUsageStale) {
		t.Fatalf("reservation after Drive sample became stale = %v, want ErrExternalUsageStale", err)
	}
}

func TestTier3ReservationSettlementAtomicallyReconcilesUsage(t *testing.T) {
	store := openTestStoreWithOptions(t, Options{Tier3Enabled: true})
	now := time.Now()
	if err := store.ConfigureQuota(Drive, Tier3HardLimit, Tier3HardLimit, 0); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileTierUsage(Drive, 1024, 4096, now); err != nil {
		t.Fatal(err)
	}
	if err := store.TryReserve(Drive, "archive-upload", 2048, false, now); err != nil {
		t.Fatal(err)
	}
	if err := store.SettleExternalReservation("archive-upload", 3072, 4096, now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	quota, err := store.GetQuota(Drive)
	if err != nil {
		t.Fatal(err)
	}
	if quota.UsedBytes != 3072 || quota.ExternalBytes != 4096 || quota.ReservedBytes != 0 || !quota.ExternalMeasuredAt.Equal(now.Add(time.Second)) {
		t.Fatalf("settled Drive quota = %#v", quota)
	}
}

func TestTier3SettlementKeepsReservationWhenObservedUsageExceedsLimit(t *testing.T) {
	store := openTestStoreWithOptions(t, Options{Tier3Enabled: true})
	now := time.Now()
	if err := store.ConfigureQuota(Drive, Tier3HardLimit, Tier3HardLimit, 0); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileTierUsage(Drive, 0, 0, now); err != nil {
		t.Fatal(err)
	}
	if err := store.TryReserve(Drive, "near-limit", 1024, false, now); err != nil {
		t.Fatal(err)
	}
	err := store.SettleExternalReservation("near-limit", Tier3HardLimit+1, 0, now.Add(time.Second))
	if !errors.Is(err, ErrHardLimit) {
		t.Fatalf("over-limit settlement = %v, want ErrHardLimit", err)
	}
	quota, err := store.GetQuota(Drive)
	if err != nil {
		t.Fatal(err)
	}
	reservation, reservationErr := store.GetReservation("near-limit")
	if reservationErr != nil || reservation.Bytes != 1024 || quota.ReservedBytes != 1024 || quota.UsedBytes != 0 {
		t.Fatalf("failed settlement changed quota: quota=%#v reservation=%#v err=%v", quota, reservation, reservationErr)
	}
}

func TestTier2CommitKeepsOtherReservationsInsideHardLimit(t *testing.T) {
	store := openTestStore(t)
	now := time.Now()
	if err := store.ConfigureQuota(USA, Tier2HardLimit, Tier2HighWater, 0); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileExternalUsage(USA, 0, now); err != nil {
		t.Fatal(err)
	}
	first := int64(8192)
	second := Tier2HardLimit - first - 100
	if err := store.TryReserve(USA, "first", first, false, now); err != nil {
		t.Fatal(err)
	}
	if err := store.TryReserve(USA, "second", second, true, now); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileExternalUsage(USA, 101, now); !errors.Is(err, ErrHardLimit) {
		t.Fatalf("over-limit external update = %v, want ErrHardLimit", err)
	}
	if err := store.CommitReservation("first", first); !errors.Is(err, ErrHardLimit) {
		t.Fatalf("commit exceeding aggregate reservations = %v, want ErrHardLimit", err)
	}
}

func TestVersionOneQuotaSchemaMigratesExternalUsageColumns(t *testing.T) {
	path := filepath.Join(t.TempDir(), "region_index.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	for _, statement := range []string{
		`CREATE TABLE schema_meta (version INTEGER NOT NULL)`,
		`INSERT INTO schema_meta(version) VALUES(1)`,
		`CREATE TABLE tier_quota (
			tier INTEGER PRIMARY KEY,
			hard_limit INTEGER NOT NULL,
			high_water INTEGER NOT NULL,
			used_bytes INTEGER NOT NULL,
			reserved_bytes INTEGER NOT NULL DEFAULT 0
		)`,
	} {
		if _, err := db.Exec(statement); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	store, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	var version int
	if err := store.db.QueryRow(`SELECT version FROM schema_meta`).Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version != 3 {
		t.Fatalf("schema version = %d, want 3", version)
	}
	if err := store.ConfigureQuota(USA, Tier2HardLimit, Tier2HighWater, 0); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	if err := store.ReconcileExternalUsage(USA, 0, now); err != nil {
		t.Fatal(err)
	}
	if err := store.TryReserve(USA, "migrated-index", 1, false, now); err != nil {
		t.Fatalf("reserve after migration: %v", err)
	}
}

func TestConcurrentQuotaReservationsCannotExceedHardLimit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "region_index.db")
	first, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	second, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	if err := first.ConfigureQuota(India, 10, 10, 0); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	var mu sync.Mutex
	successes := 0
	errs := make([]error, 0)
	for i := 0; i < 40; i++ {
		store := first
		if i%2 == 1 {
			store = second
		}
		wg.Add(1)
		go func(i int, store *Store) {
			defer wg.Done()
			err := store.TryReserve(India, fmt.Sprintf("reservation-%d", i), 1, true, time.Now())
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				successes++
			} else if !errors.Is(err, ErrHardLimit) {
				errs = append(errs, err)
			}
		}(i, store)
	}
	wg.Wait()
	if len(errs) != 0 {
		t.Fatalf("unexpected reservation errors: %v", errs)
	}
	if successes != 10 {
		t.Fatalf("successful reservations = %d, want 10", successes)
	}
	quota, err := first.GetQuota(India)
	if err != nil {
		t.Fatal(err)
	}
	if quota.ReservedBytes != 10 || quota.UsedBytes+quota.ReservedBytes > quota.HardLimit {
		t.Fatalf("concurrent reservations exceeded quota: %#v", quota)
	}
}
