package helperbackend

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/helperipc"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
)

const testHash = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

func TestUpdatePlayersBlocksAndQueuesPredictedRemoteRegions(t *testing.T) {
	store, now := openStore(t)
	near := addWarmRegion(t, store, now, 2, 0)
	far := addWarmRegion(t, store, now, 5, 0)
	var requested []index.Key
	backend, err := New(store, func(_ context.Context, key index.Key) error {
		requested = append(requested, key)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	backend.clock = func() time.Time { return now }

	blocked, err := backend.UpdatePlayers(context.Background(), []helperipc.Player{{Dimension: "overworld", X: 0, Z: 0}}, now)
	if err != nil {
		t.Fatal(err)
	}
	if len(blocked) != 1 || blocked[0].RegionX != 2 || blocked[0].RegionZ != 0 {
		t.Fatalf("blocked regions = %#v, want only near region", blocked)
	}
	if len(requested) != 1 || requested[0] != near {
		t.Fatalf("recall requests = %#v, want %v", requested, near)
	}

	blocked, err = backend.UpdatePlayers(context.Background(), []helperipc.Player{{Dimension: "overworld", X: 0, Z: 0, VelocityX: 100}}, now)
	if err != nil {
		t.Fatal(err)
	}
	if len(blocked) != 2 || blocked[0].RegionX != 2 || blocked[1].RegionX != 5 {
		t.Fatalf("projected blocked regions = %#v, want regions 2 and 5", blocked)
	}
	if len(requested) != 2 || requested[1] != far {
		t.Fatalf("projected recall requests = %#v, want %v", requested, far)
	}
}

func TestRecallRequestsRetryAfterCooldownAndClearOnFailure(t *testing.T) {
	store, now := openStore(t)
	key := addWarmRegion(t, store, now, 1, -1)
	calls := 0
	backend, err := New(store, func(context.Context, index.Key) error {
		calls++
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	backend.clock = func() time.Time { return now }
	region := helperipc.Region{Dimension: key.Dimension, RegionX: int(key.RegionX), RegionZ: int(key.RegionZ)}
	if err := backend.Recall(context.Background(), region); err != nil {
		t.Fatal(err)
	}
	if err := backend.Recall(context.Background(), region); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("recall calls before cooldown = %d, want 1", calls)
	}

	backend.clock = func() time.Time { return now.Add(recallInterval) }
	if err := backend.Recall(context.Background(), region); err != nil {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Fatalf("recall calls after cooldown = %d, want 2", calls)
	}

	failure := context.DeadlineExceeded
	backend.queueRecall = func(context.Context, index.Key) error { return failure }
	backend.clock = func() time.Time { return now.Add(2 * recallInterval) }
	if err := backend.Recall(context.Background(), region); err != failure {
		t.Fatalf("failed recall request = %v, want %v", err, failure)
	}
	backend.queueRecall = func(context.Context, index.Key) error {
		calls++
		return nil
	}
	if err := backend.Recall(context.Background(), region); err != nil {
		t.Fatal(err)
	}
	if calls != 3 {
		t.Fatalf("recall retry calls = %d, want 3", calls)
	}
}

func TestLoadedRegionSnapshotIsSortedCopiedAndExpires(t *testing.T) {
	store, now := openStore(t)
	backend, err := New(store, func(context.Context, index.Key) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	clock := now
	backend.clock = func() time.Time { return clock }
	input := []helperipc.Region{
		{Dimension: "nether", RegionX: 1, RegionZ: 2},
		{Dimension: "overworld", RegionX: -1, RegionZ: 3},
		{Dimension: "nether", RegionX: 1, RegionZ: 2},
	}
	if err := backend.UpdateLoadedRegions(context.Background(), input, now); err != nil {
		t.Fatal(err)
	}
	input[0].RegionX = 99
	regions, at, fresh := backend.LoadedRegionSnapshot()
	want := []helperipc.Region{{Dimension: "nether", RegionX: 1, RegionZ: 2}, {Dimension: "overworld", RegionX: -1, RegionZ: 3}}
	if !fresh || !at.Equal(now) || len(regions) != len(want) || regions[0] != want[0] || regions[1] != want[1] {
		t.Fatalf("snapshot = %#v at %v fresh %v, want %#v", regions, at, fresh, want)
	}
	regions[0].RegionX = 77
	copyOfRegions, _, fresh := backend.LoadedRegionSnapshot()
	if !fresh || copyOfRegions[0] != want[0] {
		t.Fatalf("snapshot was modified through returned slice: %#v", copyOfRegions)
	}
	clock = now.Add(helperipc.SnapshotFreshness + time.Second)
	if _, _, fresh := backend.LoadedRegionSnapshot(); fresh {
		t.Fatal("stale loaded-region snapshot remained trusted")
	}
}

func TestPinOnlyWorksForActiveLocalRegion(t *testing.T) {
	store, now := openStore(t)
	local := index.Region{
		Key:          index.Key{Dimension: "overworld", RegionX: 0, RegionZ: 0},
		Filename:     "r.0.0.mca",
		Tier:         index.India,
		State:        index.Active,
		RawBytes:     8192,
		StoredBytes:  8192,
		SHA256:       testHash,
		LastAccessed: now,
		LastModified: now,
		TierChanged:  now,
	}
	if err := store.InsertLocal(local); err != nil {
		t.Fatal(err)
	}
	remote := addWarmRegion(t, store, now, 3, 0)
	backend, err := New(store, func(context.Context, index.Key) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if err := backend.Pin(context.Background(), helperipc.Region{Dimension: "overworld", RegionX: 0, RegionZ: 0}); err != nil {
		t.Fatal(err)
	}
	if err := backend.Pin(context.Background(), helperipc.Region{Dimension: "overworld", RegionX: int(remote.RegionX), RegionZ: int(remote.RegionZ)}); err != index.ErrConflict {
		t.Fatalf("pin remote region = %v, want conflict", err)
	}
}

func openStore(t *testing.T) (*index.Store, time.Time) {
	t.Helper()
	store, err := index.Open(filepath.Join(t.TempDir(), "region_index.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("close index: %v", err)
		}
	})
	return store, time.Unix(1_800_000_000, 0)
}

func addWarmRegion(t *testing.T, store *index.Store, now time.Time, x, z int64) index.Key {
	t.Helper()
	key := index.Key{Dimension: "overworld", RegionX: x, RegionZ: z}
	if err := store.InsertLocal(index.Region{
		Key:          key,
		Filename:     "r." + itoa(x) + "." + itoa(z) + ".mca",
		Tier:         index.India,
		State:        index.Active,
		RawBytes:     8192,
		StoredBytes:  8192,
		SHA256:       testHash,
		LastAccessed: now,
		LastModified: now,
		TierChanged:  now,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.GetQuota(index.USA); errors.Is(err, index.ErrNotFound) {
		if err := store.ConfigureQuota(index.USA, index.Tier2HardLimit, index.Tier2HighWater, 0); err != nil {
			t.Fatal(err)
		}
	} else if err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileExternalUsage(index.USA, 0, now); err != nil {
		t.Fatal(err)
	}
	if err := store.BeginMove(key, index.USA, now); err != nil {
		t.Fatal(err)
	}
	reservation := "warm-region-" + itoa(x) + "-" + itoa(z)
	if err := store.TryReserve(index.USA, reservation, 8192, false, now); err != nil {
		t.Fatal(err)
	}
	if err := store.ReadyMove(key, index.USA, 8192, testHash, testHash, reservation); err != nil {
		t.Fatal(err)
	}
	if err := store.CommitMove(key, index.USA, now); err != nil {
		t.Fatal(err)
	}
	return key
}

func itoa(value int64) string {
	return fmt.Sprintf("%d", value)
}
