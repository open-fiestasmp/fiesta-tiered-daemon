package procscan

import (
	"reflect"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/eviction"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
)

func TestMountMappingProtectsOpenRegion(t *testing.T) {
	now := time.Now()
	snapshot := Snapshot{At: now, Paths: []string{
		"/visible/region/r.1.2.mca (deleted)",
		"/visible-other/region/r.1.2.mca",
	}}
	mapped, err := snapshot.WithMounts([]Mount{{Visible: "/visible", Backing: "/backing"}})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"/backing/region/r.1.2.mca (deleted)", "/visible-other/region/r.1.2.mca"}
	if !mapped.At.Equal(now) || !reflect.DeepEqual(mapped.Paths, want) {
		t.Fatalf("mapped snapshot = %#v", mapped)
	}
	decision := eviction.EvaluateReadyRemoval(index.Key{Dimension: "overworld", RegionX: 1, RegionZ: 2},
		[]string{"/backing/region/r.1.2.mca"}, now.Add(-5*time.Hour), eviction.Evidence{
			Now: now, IdleTTL: 4 * time.Hour, AccessSnapshotAt: now, AccessVerified: true,
			TrackingStartedAt: now.Add(-6 * time.Hour), ProximityBarrierAt: now, ProximityBarrierHeld: true,
			PlayerSnapshotAt: now, PlayerSnapshotVerified: true,
			ChunkyBarrierAt: now, ChunkyBarrierHeld: true,
			EvictionGateAt: now, EvictionGateHeld: true,
			FDScanAt: mapped.At, FDScanVerified: true, OpenFDPaths: mapped.Paths,
		})
	if decision.Eligible || !reflect.DeepEqual(decision.Reasons, []string{"Paper still has a bundle member open"}) {
		t.Fatalf("open region was not blocked: %#v", decision)
	}
}

func TestMountMappingRejectsAmbiguousPaths(t *testing.T) {
	for _, mounts := range [][]Mount{
		nil,
		{{Visible: "/", Backing: "/backing"}},
		{{Visible: "/visible/../other", Backing: "/backing"}},
		{{Visible: "/visible", Backing: "/backing"}, {Visible: "/visible/region", Backing: "/other"}},
	} {
		if _, err := (Snapshot{}).WithMounts(mounts); err == nil {
			t.Errorf("accepted invalid mappings: %#v", mounts)
		}
	}
	if _, err := (Snapshot{Paths: []string{"/visible/../other"}}).WithMounts([]Mount{{Visible: "/visible", Backing: "/backing"}}); err == nil {
		t.Fatal("accepted unclean process path")
	}
}
