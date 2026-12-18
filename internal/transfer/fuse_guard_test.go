package transfer

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/regionfs"
)

type emptyCatalog struct{}

func (emptyCatalog) PrepareMount(context.Context) error { return nil }
func (emptyCatalog) Lookup(context.Context, string) (regionfs.FileMeta, bool, error) {
	return regionfs.FileMeta{}, false, nil
}
func (emptyCatalog) List(context.Context) ([]regionfs.FileMeta, error) { return nil, nil }
func (emptyCatalog) Restore(context.Context, string) error             { return nil }

func TestFUSEGuardBlocksLookupsUntilReleased(t *testing.T) {
	rootPath := t.TempDir()
	if err := os.WriteFile(filepath.Join(rootPath, "r.0.0.mca"), make([]byte, 8192), 0600); err != nil {
		t.Fatal(err)
	}
	root, err := regionfs.NewRoot(rootPath, emptyCatalog{})
	if err != nil {
		t.Fatal(err)
	}
	fs.NewNodeFS(root, &fs.Options{})
	paper := &stackPaperPermit{pid: os.Getpid(), at: time.Now()}
	guard := &FUSEGuard{Base: &chunkyTestGuard{permit: paper}, Gate: root}
	permit, err := guard.Acquire(context.Background(), index.Key{Dimension: "overworld"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer permit.Close()
	evidence, err := permit.Snapshot(context.Background())
	if err != nil || !evidence.EvictionGateHeld || evidence.EvictionGateAt.IsZero() {
		t.Fatalf("missing FUSE evidence: %+v, %v", evidence, err)
	}
	if p, ok := permit.(PaperPermit); !ok || p.PaperPID() != os.Getpid() {
		t.Fatal("FUSE guard lost Paper identity")
	}
	started, done := make(chan struct{}), make(chan struct{})
	go func() {
		close(started)
		var out fuse.EntryOut
		_, _ = root.Lookup(context.Background(), "r.0.0.mca", &out)
		close(done)
	}()
	<-started
	select {
	case <-done:
		t.Fatal("lookup completed while the FUSE gate was held")
	case <-time.After(30 * time.Millisecond):
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if unlock, err := root.LockEvictionContext(ctx); !errors.Is(err, context.DeadlineExceeded) || unlock != nil {
		t.Fatalf("second lock should time out: %v", err)
	}
	if err := permit.Close(); err != nil || !paper.closed {
		t.Fatalf("close: %v, Paper closed %v", err, paper.closed)
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("lookup remained blocked after releasing the gate")
	}
	if _, err := permit.Snapshot(context.Background()); err == nil {
		t.Fatal("closed permit produced evidence")
	}
}

func TestFUSEGuardCancellationReleasesBasePermit(t *testing.T) {
	root, err := regionfs.NewRoot(t.TempDir(), emptyCatalog{})
	if err != nil {
		t.Fatal(err)
	}
	unlock := root.LockEviction()
	defer unlock()
	paper := &stackPaperPermit{pid: os.Getpid(), at: time.Now()}
	guard := &FUSEGuard{Base: &chunkyTestGuard{permit: paper}, Gate: root}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if permit, err := guard.Acquire(ctx, index.Key{Dimension: "overworld"}, nil); !errors.Is(err, context.DeadlineExceeded) || permit != nil || !paper.closed {
		t.Fatalf("canceled acquisition: permit %v, error %v, Paper closed %v", permit, err, paper.closed)
	}
}
