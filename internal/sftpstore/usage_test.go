package sftpstore

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func usageFixture(t *testing.T) (*Store, *localRemote, string) {
	t.Helper()
	remoteRoot := t.TempDir()
	accountRoot := "/home/fiesta"
	tier2Root := "/home/fiesta/regions"
	for _, dir := range []string{"home", "home/fiesta", "home/fiesta/regions", "home/fiesta/backups", "home/fiesta/regions/objects", "home/fiesta/regions/.staging"} {
		if err := os.MkdirAll(filepath.Join(remoteRoot, dir), 0700); err != nil {
			t.Fatal(err)
		}
	}
	remote := &localRemote{root: remoteRoot}
	store := newStore(tier2Root, func(context.Context) (remoteFS, error) { return remote, nil })
	return store, remote, accountRoot
}

func writeRemoteFixture(t *testing.T, remote *localRemote, name string, data []byte) {
	t.Helper()
	filename := remote.local(name)
	if err := os.MkdirAll(filepath.Dir(filename), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filename, data, 0600); err != nil {
		t.Fatal(err)
	}
}

func TestMeasureAccountUsageSeparatesTier2FromOtherFiestaFiles(t *testing.T) {
	store, remote, accountRoot := usageFixture(t)
	writeRemoteFixture(t, remote, "/home/fiesta/backups/world.zip", []byte("backup"))
	writeRemoteFixture(t, remote, "/home/fiesta/regions/objects/region.mca", []byte("terrain"))
	writeRemoteFixture(t, remote, "/home/fiesta/regions/.staging/upload.part", []byte("stage"))
	usage, err := store.MeasureAccountUsage(context.Background(), accountRoot)
	if err != nil {
		t.Fatal(err)
	}
	if usage.Tier2LogicalBytes != 12 || usage.ExternalLogicalBytes != 6 || usage.Files != 3 || usage.MeasuredAt.IsZero() {
		t.Fatalf("usage = %#v", usage)
	}
	if usage.FreeBytes == 0 {
		t.Fatal("free-space measurement is missing")
	}
}

func TestMeasureAccountUsageRejectsSymlinks(t *testing.T) {
	store, remote, accountRoot := usageFixture(t)
	target := filepath.Join(t.TempDir(), "outside")
	if err := os.WriteFile(target, []byte("outside"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, remote.local("/home/fiesta/backups/linked")); err != nil {
		t.Fatal(err)
	}
	if _, err := store.MeasureAccountUsage(context.Background(), accountRoot); err == nil {
		t.Fatal("accepted symlink in account usage tree")
	}
}

func TestMeasureAccountUsageRejectsIncompleteAndOverlappingRoots(t *testing.T) {
	store, _, _ := usageFixture(t)
	if _, err := store.MeasureAccountUsage(context.Background(), "/home/elsewhere"); err == nil {
		t.Fatal("accepted account root that does not contain Tier 2")
	}
	if _, err := store.MeasureAccountUsage(context.Background(), "/"); err == nil {
		t.Fatal("accepted filesystem root as account root")
	}
}

type changingRemote struct {
	*localRemote
	triggerPath string
	changePath  string
	changed     bool
}

func (r *changingRemote) ReadDir(name string) ([]os.FileInfo, error) {
	entries, err := r.localRemote.ReadDir(name)
	if err != nil {
		return nil, err
	}
	if name == r.triggerPath && !r.changed {
		r.changed = true
		if err := os.WriteFile(r.local(r.changePath), []byte("changed while measuring"), 0600); err != nil {
			return nil, err
		}
	}
	return entries, nil
}

func TestMeasureAccountUsageRejectsChangingFile(t *testing.T) {
	store, base, accountRoot := usageFixture(t)
	name := "/home/fiesta/backups/world.zip"
	writeRemoteFixture(t, base, name, []byte("before"))
	remote := &changingRemote{
		localRemote: base,
		triggerPath: "/home/fiesta/backups",
		changePath:  name,
	}
	store.open = func(context.Context) (remoteFS, error) { return remote, nil }
	if _, err := store.MeasureAccountUsage(context.Background(), accountRoot); err == nil {
		t.Fatal("accepted a file changed during usage measurement")
	}
}

type lateChangingRemote struct {
	*localRemote
	triggerPath string
	changePath  string
	changed     bool
}

func (r *lateChangingRemote) ReadDir(name string) ([]os.FileInfo, error) {
	if name == r.triggerPath && !r.changed {
		r.changed = true
		if err := os.WriteFile(r.local(r.changePath), []byte("changed after directory scan"), 0600); err != nil {
			return nil, err
		}
	}
	return r.localRemote.ReadDir(name)
}

func TestMeasureAccountUsageRechecksEarlierEntries(t *testing.T) {
	store, base, accountRoot := usageFixture(t)
	name := "/home/fiesta/backups/world.zip"
	writeRemoteFixture(t, base, name, []byte("before"))
	remote := &lateChangingRemote{
		localRemote: base,
		triggerPath: "/home/fiesta/regions",
		changePath:  name,
	}
	store.open = func(context.Context) (remoteFS, error) { return remote, nil }
	if _, err := store.MeasureAccountUsage(context.Background(), accountRoot); err == nil {
		t.Fatal("accepted a file changed after its directory was scanned")
	}
}

type concurrentUsageRemote struct {
	*localRemote
	active atomic.Int32
	peak   atomic.Int32
}

func (r *concurrentUsageRemote) Lstat(name string) (os.FileInfo, error) {
	info, err := r.localRemote.Lstat(name)
	if err != nil || !info.Mode().IsRegular() {
		return info, err
	}
	active := r.active.Add(1)
	defer r.active.Add(-1)
	for peak := r.peak.Load(); active > peak; peak = r.peak.Load() {
		if r.peak.CompareAndSwap(peak, active) {
			break
		}
	}
	time.Sleep(10 * time.Millisecond)
	return info, nil
}

func TestMeasureAccountUsageBoundsConcurrentFileRechecks(t *testing.T) {
	store, base, accountRoot := usageFixture(t)
	for i := range 32 {
		writeRemoteFixture(t, base, fmt.Sprintf("/home/fiesta/backups/file-%02d", i), []byte("backup"))
	}
	remote := &concurrentUsageRemote{localRemote: base}
	store.open = func(context.Context) (remoteFS, error) { return remote, nil }
	if _, err := store.MeasureAccountUsage(context.Background(), accountRoot); err != nil {
		t.Fatal(err)
	}
	if got := remote.peak.Load(); got < 2 || got > usageRecheckWorkers {
		t.Fatalf("peak concurrent file checks = %d, want between 2 and %d", got, usageRecheckWorkers)
	}
}
