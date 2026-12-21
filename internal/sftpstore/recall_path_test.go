package sftpstore

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
)

type recallStatRemote struct {
	remoteFS
	mu    sync.Mutex
	stats map[string]int
}

func (r *recallStatRemote) Lstat(name string) (os.FileInfo, error) {
	r.mu.Lock()
	r.stats[name]++
	r.mu.Unlock()
	return r.remoteFS.Lstat(name)
}

func TestFetchChecksRootOnce(t *testing.T) {
	source, key, _ := fixture(t)
	local := &localRemote{root: t.TempDir()}
	if err := os.MkdirAll(local.local("/parent/tier2"), 0700); err != nil {
		t.Fatal(err)
	}
	remote := &recallStatRemote{remoteFS: local, stats: make(map[string]int)}
	store := newStore("/parent/tier2", func(context.Context) (remoteFS, error) { return remote, nil })
	manifest, err := store.Put(context.Background(), source, key)
	if err != nil {
		t.Fatal(err)
	}
	clear(remote.stats)
	prepared, err := store.Fetch(context.Background(), key, t.TempDir(), manifest.BundleSHA256, testLedger(t, 1))
	if err != nil {
		t.Fatal(err)
	}
	defer prepared.Cleanup()
	for _, name := range []string{"/parent", "/parent/tier2"} {
		if remote.stats[name] != 1 {
			t.Errorf("%s checked %d times, want once", name, remote.stats[name])
		}
	}
	if err := os.Rename(local.local("/parent/tier2"), filepath.Join(local.root, "removed")); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Fetch(context.Background(), key, t.TempDir(), manifest.BundleSHA256, testLedger(t, 1)); err == nil || errors.Is(err, objectstore.ErrObjectAbsent) {
		t.Fatalf("missing root must not be treated as an absent object: %v", err)
	}
}

type canonicalRemote struct {
	remoteFS
	resolved string
	err      error
}

func (r canonicalRemote) RealPath(string) (string, error) { return r.resolved, r.err }

func TestVerifyRemoteDirsChecksCanonicalPath(t *testing.T) {
	local := &localRemote{root: t.TempDir()}
	if err := os.MkdirAll(local.local("/parent/tier2"), 0700); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, resolved string
		err            error
		ok             bool
	}{
		{"valid", "/parent/tier2", nil, true},
		{"symlink ancestor", "/elsewhere/tier2", nil, false},
		{"unavailable", "", os.ErrNotExist, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := verifyRemoteDirs(canonicalRemote{local, tc.resolved, tc.err}, "/parent/tier2")
			if (err == nil) != tc.ok {
				t.Fatalf("verification = %v", err)
			}
		})
	}
	if err := os.Symlink(local.local("/parent/tier2"), local.local("/parent/linked")); err != nil {
		t.Fatal(err)
	}
	if err := verifyRemoteDirs(canonicalRemote{remoteFS: local, resolved: "/parent/linked"}, "/parent/linked"); err == nil {
		t.Fatal("accepted a symlinked root")
	}
}
