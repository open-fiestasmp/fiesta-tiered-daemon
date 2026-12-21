package transfer

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/eviction"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/procscan"
)

type descriptorTestPermit struct {
	pid    int
	closed bool
}

func (p *descriptorTestPermit) PaperPID() int { return p.pid }
func (p *descriptorTestPermit) Close() error {
	p.closed = true
	return nil
}
func (p *descriptorTestPermit) Snapshot(context.Context) (eviction.Evidence, error) {
	return eviction.Evidence{EvictionGateHeld: true, ProximityBarrierHeld: true}, nil
}

func TestDescriptorGuardScansWhilePermitIsHeld(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "r.1.2.mca")
	if err := os.WriteFile(path, []byte("region"), 0600); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	backing := filepath.Join(t.TempDir(), "backing")
	permit := &descriptorTestPermit{pid: os.Getpid()}
	base := &chunkyTestGuard{permit: permit}
	guard := &DescriptorGuard{Base: base, Mounts: []procscan.Mount{{Visible: dir, Backing: backing}}}
	key := index.Key{Dimension: "overworld", RegionX: 1, RegionZ: 2}
	held, err := guard.Acquire(context.Background(), key, []string{filepath.Join(backing, filepath.Base(path))})
	if err != nil {
		t.Fatal(err)
	}
	evidence, err := held.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if permit.closed || !evidence.FDScanVerified || !evidence.EvictionGateHeld ||
		!slices.Contains(evidence.OpenFDPaths, filepath.Join(backing, filepath.Base(path))) {
		t.Fatalf("descriptor evidence missing while held: %#v", evidence)
	}
	if err := held.Close(); err != nil || !permit.closed {
		t.Fatalf("close: %v, closed %v", err, permit.closed)
	}
}

func TestDescriptorGuardRejectsUncoveredPathsAndUnknownProcess(t *testing.T) {
	base := &chunkyTestGuard{permit: &descriptorTestPermit{}}
	guard := &DescriptorGuard{Base: base, Mounts: []procscan.Mount{{Visible: "/visible", Backing: "/backing"}}}
	key := index.Key{Dimension: "overworld"}
	for _, path := range []string{"/backing-other/r.0.0.mca", "/backing/../other", "relative"} {
		if _, err := guard.Acquire(context.Background(), key, []string{path}); err == nil {
			t.Errorf("accepted uncovered path %q", path)
		}
	}
	if base.acquires != 0 {
		t.Fatal("invalid paths acquired the base guard")
	}
	if _, err := guard.Acquire(context.Background(), key, []string{"/backing/r.0.0.mca"}); err == nil {
		t.Fatal("accepted missing Paper PID")
	}
	if !base.permit.(*descriptorTestPermit).closed {
		t.Fatal("invalid Paper permit was not released")
	}
	permit := &descriptorTestPermit{pid: 2147483647}
	base.permit = permit
	held, err := guard.Acquire(context.Background(), key, []string{"/backing/r.0.0.mca"})
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	if _, err := held.Snapshot(context.Background()); err == nil || errors.Is(err, context.Canceled) {
		t.Fatalf("expected process scan failure, got %v", err)
	}
}
