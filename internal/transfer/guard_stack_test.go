package transfer

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/chunkylock"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/eviction"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/procscan"
)

type stackPaperPermit struct {
	pid    int
	at     time.Time
	closed bool
}

func (p *stackPaperPermit) PaperPID() int { return p.pid }

func (p *stackPaperPermit) Snapshot(context.Context) (eviction.Evidence, error) {
	return eviction.Evidence{
		ProximityBarrierAt: p.at, ProximityBarrierHeld: !p.closed,
		PlayerSnapshotAt: time.Now(), PlayerSnapshotVerified: !p.closed,
		EvictionGateAt: p.at, EvictionGateHeld: !p.closed,
	}, nil
}

func (p *stackPaperPermit) Close() error {
	p.closed = true
	return nil
}

func TestGuardStackBlocksOpenRegionAndReleasesBarriers(t *testing.T) {
	dir := t.TempDir()
	visible := filepath.Join(dir, "visible")
	backing := filepath.Join(dir, "backing")
	quotaPath := filepath.Join(dir, "quota")
	for _, path := range []string{visible, backing, quotaPath} {
		if err := os.Mkdir(path, 0700); err != nil {
			t.Fatal(err)
		}
	}
	lockPath := filepath.Join(dir, "chunky.lock")
	if err := os.WriteFile(lockPath, nil, 0600); err != nil {
		t.Fatal(err)
	}
	lock, err := chunkylock.Open(lockPath)
	if err != nil {
		t.Fatal(err)
	}
	name := "r.0.0.mca"
	if err := os.WriteFile(filepath.Join(visible, name), make([]byte, 8192), 0600); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(filepath.Join(visible, name))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	paper := &stackPaperPermit{pid: os.Getpid(), at: time.Now()}
	base := &chunkyTestGuard{permit: paper}
	guard := &QuotaGuard{
		Base: &ChunkyGuard{
			Base: &DescriptorGuard{
				Base:   base,
				Mounts: []procscan.Mount{{Visible: visible, Backing: backing}},
			},
			Lock: lock,
		},
		SubvolumePath: quotaPath, Runner: quotaTestRunner{path: quotaPath},
	}
	key := index.Key{Dimension: "overworld"}
	path := filepath.Join(backing, name)
	permit, err := guard.Acquire(context.Background(), key, []string{path})
	if err != nil {
		t.Fatal(err)
	}
	defer permit.Close()
	evidence, err := permit.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	evidence.Now = time.Now()
	evidence.IdleTTL = 4 * time.Hour
	decision := eviction.EvaluateReadyRemoval(key, []string{path}, time.Now().Add(-5*time.Hour), evidence)
	if decision.Eligible || !strings.Contains(strings.Join(decision.Reasons, " "), "bundle member open") {
		t.Fatalf("open region was not blocked: %#v", decision)
	}
	if _, err := lock.TryAcquire(); err == nil {
		t.Fatal("Chunky lock released before permit close")
	}
	if err := permit.Close(); err != nil || !paper.closed {
		t.Fatalf("release: %v, paper closed %v", err, paper.closed)
	}
	lease, err := lock.TryAcquire()
	if err != nil {
		t.Fatalf("Chunky lock was not released: %v", err)
	}
	_ = lease.Close()
}
