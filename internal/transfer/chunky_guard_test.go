package transfer

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/chunkylock"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/eviction"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
)

type chunkyTestGuard struct {
	acquires int
	permit   Permit
	err      error
}

func (g *chunkyTestGuard) Acquire(context.Context, index.Key, []string) (Permit, error) {
	g.acquires++
	return g.permit, g.err
}

type chunkyTestPermit struct {
	closed bool
}

func (*chunkyTestPermit) Snapshot(context.Context) (eviction.Evidence, error) {
	return eviction.Evidence{}, nil
}

func (p *chunkyTestPermit) Close() error {
	p.closed = true
	return nil
}

func TestChunkyGuardHoldsTaskLockForPermitLifetime(t *testing.T) {
	path := filepath.Join(t.TempDir(), "active-task.lock")
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	lock, err := chunkylock.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	base := &chunkyTestGuard{permit: &chunkyTestPermit{}}
	guard := &ChunkyGuard{Base: base, Lock: lock}
	permit, err := guard.Acquire(context.Background(), index.Key{Dimension: "overworld"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	evidence, err := permit.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !evidence.ChunkyBarrierHeld || time.Since(evidence.ChunkyBarrierAt) > time.Second {
		t.Fatalf("Chunky barrier evidence = %#v", evidence)
	}
	if _, err := lock.TryAcquire(); !errors.Is(err, chunkylock.ErrBusy) {
		t.Fatalf("Chunky lock was released before permit close: %v", err)
	}
	if err := permit.Close(); err != nil {
		t.Fatal(err)
	}
	lease, err := lock.TryAcquire()
	if err != nil {
		t.Fatalf("Chunky lock remained held after permit close: %v", err)
	}
	_ = lease.Close()
}

func TestChunkyGuardFailsClosedWhenChunkyIsBusy(t *testing.T) {
	path := filepath.Join(t.TempDir(), "active-task.lock")
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	lock, err := chunkylock.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	active, err := lock.TryAcquire()
	if err != nil {
		t.Fatal(err)
	}
	defer active.Close()
	base := &chunkyTestGuard{permit: &chunkyTestPermit{}}
	guard := &ChunkyGuard{Base: base, Lock: lock}
	if _, err := guard.Acquire(context.Background(), index.Key{Dimension: "overworld"}, nil); !errors.Is(err, chunkylock.ErrBusy) {
		t.Fatalf("busy Chunky task acquisition error = %v, want ErrBusy", err)
	}
	if base.acquires != 0 {
		t.Fatal("player/FUSE guard ran while Chunky held its task lock")
	}
}

func TestChunkyGuardReleasesLockWhenBaseGuardFails(t *testing.T) {
	path := filepath.Join(t.TempDir(), "active-task.lock")
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	lock, err := chunkylock.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	wantErr := errors.New("base gate failed")
	guard := &ChunkyGuard{Base: &chunkyTestGuard{err: wantErr}, Lock: lock}
	if _, err := guard.Acquire(context.Background(), index.Key{Dimension: "overworld"}, nil); !errors.Is(err, wantErr) {
		t.Fatalf("acquire error = %v, want base error", err)
	}
	lease, err := lock.TryAcquire()
	if err != nil {
		t.Fatalf("Chunky lock remained held after base failure: %v", err)
	}
	_ = lease.Close()
}
