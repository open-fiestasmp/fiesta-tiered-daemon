package transfer

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/chunkylock"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/startup"
)

func TestOfflineSessionRetainsBarriersAcrossDimensions(t *testing.T) {
	base := t.TempDir()
	if err := os.Chmod(base, 0700); err != nil {
		t.Fatal(err)
	}
	control := filepath.Join(base, "control")
	if err := os.Mkdir(control, 0700); err != nil {
		t.Fatal(err)
	}
	roots := make(map[string]string)
	for _, dimension := range []string{"overworld", "nether", "end"} {
		root := filepath.Join(base, dimension)
		if err := os.MkdirAll(filepath.Join(root, "region"), 0700); err != nil {
			t.Fatal(err)
		}
		roots[dimension] = root
	}
	for _, path := range []string{filepath.Join(control, "control.lock"), filepath.Join(base, "chunky.lock")} {
		if err := os.WriteFile(path, nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	owner, err := startup.AcquireOwner(filepath.Join(base, "owner.lock"))
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	lock, err := chunkylock.Open(filepath.Join(base, "chunky.lock"))
	if err != nil {
		t.Fatal(err)
	}
	guard := &OfflinePaperGuard{Owner: owner, ControlDirectory: control, Roots: roots, Chunky: lock}
	session, err := guard.begin(context.Background(), func(context.Context, string) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	for dimension, root := range roots {
		lease, err := session.AcquireOffline(context.Background(), root, index.Key{Dimension: dimension})
		if err != nil {
			t.Fatal(err)
		}
		if err := lease.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := session.AcquireOffline(context.Background(), roots["end"], index.Key{Dimension: "nether"}); err == nil {
		t.Fatal("accepted a different dimension root")
	}
	if gate, err := lockPaperStartup(context.Background(), control); err == nil {
		gate.Close()
		t.Fatal("Paper startup gate was not held")
	}
	if lease, err := lock.TryAcquire(); !errors.Is(err, chunkylock.ErrBusy) {
		if lease != nil {
			_ = lease.Close()
		}
		t.Fatalf("Chunky lock = %v", err)
	}
	lease, err := session.AcquireOffline(context.Background(), roots["end"], index.Key{Dimension: "end"})
	if err != nil {
		t.Fatal(err)
	}
	closed := make(chan error, 1)
	go func() { closed <- session.Close() }()
	select {
	case <-closed:
		t.Fatal("session closed while a nested lease was held")
	case <-time.After(20 * time.Millisecond):
	}
	_ = lease.Close()
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	if _, err := session.AcquireOffline(context.Background(), roots["end"], index.Key{Dimension: "end"}); err == nil {
		t.Fatal("closed session accepted a lease")
	}
	gate, err := lockPaperStartup(context.Background(), control)
	if err != nil {
		t.Fatal(err)
	}
	_ = gate.Close()
}

func TestOfflineGuardHoldsStartupAndChunkyLocks(t *testing.T) {
	base := t.TempDir()
	if err := os.Chmod(base, 0700); err != nil {
		t.Fatal(err)
	}
	control := filepath.Join(base, "control")
	root := filepath.Join(base, "world")
	for _, dir := range []string{control, filepath.Join(root, "region")} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{filepath.Join(control, "control.lock"), filepath.Join(base, "chunky.lock")} {
		if err := os.WriteFile(name, nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	lock, err := chunkylock.Open(filepath.Join(base, "chunky.lock"))
	if err != nil {
		t.Fatal(err)
	}
	owner, err := startup.AcquireOwner(filepath.Join(base, "owner.lock"))
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	g := &OfflinePaperGuard{Owner: owner, ControlDirectory: control, Roots: map[string]string{"overworld": root}, Chunky: lock}
	key := index.Key{Dimension: "overworld"}
	stopped := func(context.Context, string) error { return nil }
	permit, err := g.acquireOffline(context.Background(), root, key, stopped)
	if err != nil {
		t.Fatal(err)
	}
	if gate, err := lockPaperStartup(context.Background(), control); err == nil {
		gate.Close()
		t.Fatal("Paper startup was not blocked")
	}
	if lease, err := lock.TryAcquire(); !errors.Is(err, chunkylock.ErrBusy) {
		if lease != nil {
			lease.Close()
		}
		t.Fatalf("Chunky lock error = %v", err)
	}
	if err := permit.Close(); err != nil {
		t.Fatal(err)
	}
	denied := errors.New("service running")
	if _, err := g.acquireOffline(context.Background(), root, key, func(context.Context, string) error { return denied }); !errors.Is(err, denied) {
		t.Fatalf("service check error = %v", err)
	}
	permit, err = g.acquireOffline(context.Background(), root, key, stopped)
	if err != nil {
		t.Fatalf("failed acquisition leaked locks: %v", err)
	}
	if err := permit.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(control, "control.sock"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if permit, err := g.acquireOffline(context.Background(), root, key, stopped); err == nil {
		permit.Close()
		t.Fatal("existing control socket was accepted")
	}
}

func TestStoppedServiceStatus(t *testing.T) {
	valid := "LoadState=loaded\nActiveState=inactive\nSubState=dead\nMainPID=0\nControlPID=0\n"
	if err := stoppedServiceStatus(valid); err != nil {
		t.Fatal(err)
	}
	for _, status := range []string{
		"ActiveState=active\nSubState=running\nMainPID=123\nControlPID=0",
		"ActiveState=inactive\nSubState=dead\nMainPID=0",
		valid + "MainPID=0\n",
		"ActiveState=inactive\nSubState=dead\nMainPID=0\nControlPID=1",
		"LoadState=not-found\nActiveState=inactive\nSubState=dead\nMainPID=0\nControlPID=0",
	} {
		if err := stoppedServiceStatus(status); err == nil {
			t.Fatalf("accepted status %q", status)
		}
	}
}
