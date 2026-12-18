package sftpstore

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/localspace"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/sftptransport"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/testutil"
)

func TestPutBoundedRejectsBeforeConnecting(t *testing.T) {
	source, key, _ := fixture(t)
	connected := false
	store := newStore("/test", func(context.Context) (remoteFS, error) {
		connected = true
		return nil, errors.New("unexpected connection")
	})
	for _, limit := range []int64{-1, 1} {
		if _, err := store.PutBounded(context.Background(), source, key, limit); err == nil {
			t.Fatalf("accepted limit %d", limit)
		}
	}
	if connected {
		t.Fatal("oversized bundle connected to remote storage")
	}
}

func TestVolumeDirectoriesNeverRecreateMissingRoot(t *testing.T) {
	remote := &localRemote{root: t.TempDir()}
	const root = "/volume/mount/regions"
	if err := os.MkdirAll(remote.local("/volume/mount"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := ensureDirsBelowRoot(remote, root, root+"/objects/dimension"); err == nil {
		t.Fatal("recreated the missing volume root")
	}
	if _, err := os.Stat(remote.local(root)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing root was created: %v", err)
	}
	if err := os.MkdirAll(remote.local(root), 0700); err != nil {
		t.Fatal(err)
	}
	if err := ensureDirsBelowRoot(remote, root, root+"/objects/dimension"); err != nil {
		t.Fatal(err)
	}
	for _, target := range []string{root + "/../escape", "/volume/mount/other", root + "-other"} {
		if err := ensureDirsBelowRoot(remote, root, target); err == nil {
			t.Fatalf("accepted path outside the volume: %s", target)
		}
	}
	if err := os.Symlink(remote.local("/volume/mount"), remote.local(root+"/linked")); err != nil {
		t.Fatal(err)
	}
	if err := ensureDirsBelowRoot(remote, root, root+"/linked/escape"); err == nil {
		t.Fatal("followed a symlink")
	}
}

func TestPutRequiresMatchingRemoteQuotaBeforeCreatingStage(t *testing.T) {
	source, key, _ := fixture(t)
	account := "/srv/fiesta"
	config := testutil.QuotaServer(t, account, index.Tier2HardLimit+1)
	remote := &localRemote{root: t.TempDir()}
	if err := os.MkdirAll(remote.local(config.Root), 0700); err != nil {
		t.Fatal(err)
	}
	store := newStore(config.Root, func(context.Context) (remoteFS, error) { return remote, nil })
	store.quotaConfig, store.authority, store.accountRoot = &config, config.Authority(), account
	if _, err := store.Put(context.Background(), source, key); err == nil || !strings.Contains(err.Error(), "quota") {
		t.Fatalf("wrong quota was accepted: %v", err)
	}
	entries, err := os.ReadDir(remote.local(config.Root))
	if err != nil || len(entries) != 0 {
		t.Fatalf("quota failure created remote data: %v", err)
	}
}

func TestPutCountsAllRemoteAccountUsageAgainstThirtyGB(t *testing.T) {
	for _, used := range []int64{index.Tier2HighWater, index.Tier2HardLimit, index.Tier2HardLimit + 1} {
		t.Run(fmt.Sprint(used), func(t *testing.T) {
			source, key, _ := fixture(t)
			account := "/srv/fiesta"
			config := testutil.QuotaServerWithUsage(t, account, index.Tier2HardLimit, used)
			remote := &localRemote{root: t.TempDir()}
			if err := os.MkdirAll(remote.local(config.Root), 0700); err != nil {
				t.Fatal(err)
			}
			store := newStore(config.Root, func(context.Context) (remoteFS, error) { return remote, nil })
			store.quotaConfig, store.authority, store.accountRoot = &config, config.Authority(), account
			if _, err := store.Put(context.Background(), source, key); err == nil || !strings.Contains(err.Error(), "quota") {
				t.Fatalf("upload with %d account bytes = %v, want quota block", used, err)
			}
			entries, err := os.ReadDir(remote.local(config.Root))
			if err != nil || len(entries) != 0 {
				t.Fatalf("quota failure created remote data: %v", err)
			}
		})
	}
}

func TestPutUsesExplicitLimitAndHighWater(t *testing.T) {
	limits, _ := index.Tier2LimitsFor(80_000_000_000)
	for _, tc := range []struct {
		name  string
		used  int64
		allow bool
	}{{"available", 0, true}, {"at high water", limits.High, false}} {
		t.Run(tc.name, func(t *testing.T) {
			source, key, _ := fixture(t)
			config := testutil.QuotaServerWithUsage(t, "/srv/fiesta", limits.Hard, tc.used)
			remote := &localRemote{root: t.TempDir()}
			if err := os.MkdirAll(remote.local(config.Root), 0700); err != nil {
				t.Fatal(err)
			}
			store := newStore(config.Root, func(context.Context) (remoteFS, error) { return remote, nil })
			store.quotaConfig, store.authority, store.accountRoot = &config, config.Authority(), "/srv/fiesta"
			store.tier2Limits = limits
			_, err := store.Put(context.Background(), source, key)
			if (err == nil) != tc.allow {
				t.Fatalf("put: %v, allowed %v", err, tc.allow)
			}
		})
	}
}

type localRemote struct {
	root                     string
	freeBytes                uint64
	loseRemoveAckOn          string
	loseRemoveDirectoryAckOn string
}

func (r *localRemote) local(name string) string {
	return filepath.Join(r.root, filepath.FromSlash(strings.TrimPrefix(path.Clean(name), "/")))
}
func (r *localRemote) FreeBytes(string) (uint64, error) {
	if r.freeBytes != 0 {
		return r.freeBytes, nil
	}
	return ^uint64(0), nil
}
func (r *localRemote) Lstat(name string) (os.FileInfo, error) { return os.Lstat(r.local(name)) }
func (r *localRemote) ReadDir(name string) ([]os.FileInfo, error) {
	entries, err := os.ReadDir(r.local(name))
	if err != nil {
		return nil, err
	}
	infos := make([]os.FileInfo, 0, len(entries))
	for _, entry := range entries {
		info, err := entry.Info()
		if err != nil {
			return nil, err
		}
		infos = append(infos, info)
	}
	return infos, nil
}
func (r *localRemote) Mkdir(name string) error              { return os.Mkdir(r.local(name), 0700) }
func (r *localRemote) Open(name string) (remoteFile, error) { return os.Open(r.local(name)) }
func (r *localRemote) Create(name string) (remoteFile, error) {
	return os.OpenFile(r.local(name), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
}
func (r *localRemote) Rename(oldname, newname string) error {
	return os.Rename(r.local(oldname), r.local(newname))
}
func (r *localRemote) Remove(name string) error {
	if err := os.Remove(r.local(name)); err != nil {
		return err
	}
	if name == r.loseRemoveAckOn {
		r.loseRemoveAckOn = ""
		return errors.New("injected lost SFTP remove acknowledgement")
	}
	return nil
}
func (r *localRemote) RemoveDirectory(name string) error {
	if err := os.Remove(r.local(name)); err != nil {
		return err
	}
	if name == r.loseRemoveDirectoryAckOn {
		r.loseRemoveDirectoryAckOn = ""
		return errors.New("injected lost SFTP remove-directory acknowledgement")
	}
	return nil
}
func (r *localRemote) RemoveAll(name string) error { return os.RemoveAll(r.local(name)) }
func (r *localRemote) Chmod(name string, mode os.FileMode) error {
	return os.Chmod(r.local(name), mode)
}
func (r *localRemote) Chtimes(name string, atime, mtime time.Time) error {
	return os.Chtimes(r.local(name), atime, mtime)
}
func (r *localRemote) Close() error { return nil }

func fixture(t *testing.T) (string, index.Key, map[string][]byte) {
	t.Helper()
	root := t.TempDir()
	key := index.Key{Dimension: "overworld", RegionX: -1, RegionZ: -1}
	want := map[string][]byte{
		"region/r.-1.-1.mca":   regionWithSidecar(),
		"region/c.-1.-32.mcc":  []byte("external terrain chunk"),
		"entities/r.-1.-1.mca": make([]byte, 8192),
		"poi/r.-1.-1.mca":      make([]byte, 8192),
	}
	for name, data := range want {
		filename := filepath.Join(root, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(filename), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filename, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	return root, key, want
}

func regionWithSidecar() []byte {
	data := make([]byte, 3*4096)
	location := 31 * 4
	data[location+2] = 2
	data[location+3] = 1
	binary.BigEndian.PutUint32(data[2*4096:2*4096+4], 1)
	data[2*4096+4] = 0x82
	return data
}

func TestPutVerifyFetchAndRemoveBundle(t *testing.T) {
	source, key, want := fixture(t)
	remoteRoot := t.TempDir()
	if err := os.Mkdir(filepath.Join(remoteRoot, "tier2"), 0700); err != nil {
		t.Fatal(err)
	}
	remote := &localRemote{root: remoteRoot}
	store := newStore("/tier2", func(context.Context) (remoteFS, error) { return remote, nil })

	manifest, err := store.Put(context.Background(), source, key)
	if err != nil {
		t.Fatal(err)
	}
	if len(manifest.Files) != len(want) || manifest.RawBytes == 0 {
		t.Fatalf("unexpected manifest: %#v", manifest)
	}
	verified, err := store.Verify(context.Background(), key, manifest.BundleSHA256)
	if err != nil || verified.BundleSHA256 != manifest.BundleSHA256 {
		t.Fatalf("verify = %#v, %v", verified, err)
	}
	second, err := store.Put(context.Background(), source, key)
	if err != nil || second.BundleSHA256 != manifest.BundleSHA256 {
		t.Fatalf("idempotent put = %#v, %v", second, err)
	}
	prepared, err := store.Fetch(context.Background(), key, t.TempDir(), manifest.BundleSHA256, testLedger(t, 1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = prepared.Cleanup() })
	for name, expected := range want {
		got, err := os.ReadFile(filepath.Join(prepared.Path, filepath.FromSlash(name)))
		if err != nil || string(got) != string(expected) {
			t.Fatalf("fetched %s differs: %v", name, err)
		}
	}
	if err := store.RemoveVerified(context.Background(), key, manifest.BundleSHA256); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Verify(context.Background(), key, manifest.BundleSHA256); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("verify after removal = %v", err)
	}
}

type countingRemote struct {
	remoteFS
	mu     sync.Mutex
	opened map[string]int
}

func (r *countingRemote) Open(name string) (remoteFile, error) {
	r.mu.Lock()
	r.opened[name]++
	r.mu.Unlock()
	return r.remoteFS.Open(name)
}

func TestFetchReadsEachMemberOnceAndRejectsCorruption(t *testing.T) {
	source, key, files := fixture(t)
	local := &localRemote{root: t.TempDir()}
	if err := os.Mkdir(local.local("/tier2"), 0700); err != nil {
		t.Fatal(err)
	}
	remote := &countingRemote{remoteFS: local, opened: make(map[string]int)}
	store := newStore("/tier2", func(context.Context) (remoteFS, error) { return remote, nil })
	manifest, err := store.Put(context.Background(), source, key)
	if err != nil {
		t.Fatal(err)
	}
	clear(remote.opened)
	staging := t.TempDir()
	ledger := testLedger(t, 1)
	prepared, err := store.Fetch(context.Background(), key, staging, manifest.BundleSHA256, ledger)
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range files {
		remoteName := path.Join(store.objectPath(key), filepath.ToSlash(name))
		if remote.opened[remoteName] != 1 {
			t.Errorf("member opened %d times: %s", remote.opened[remoteName], name)
		}
		got, err := os.ReadFile(filepath.Join(prepared.Path, filepath.FromSlash(name)))
		if err != nil || string(got) != string(want) {
			t.Errorf("recalled member differs: %s, %v", name, err)
		}
	}
	if err := prepared.Cleanup(); err != nil {
		t.Fatal(err)
	}
	member := manifest.Files[0]
	name := local.local(path.Join(store.objectPath(key), member.Component, member.Filename))
	corrupt := []byte(strings.Repeat("x", int(member.RawBytes)))
	if err := os.WriteFile(name, corrupt, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Fetch(context.Background(), key, staging, manifest.BundleSHA256, ledger); err == nil {
		t.Fatal("recalled a same-size corrupt member")
	}
	entries, err := os.ReadDir(staging)
	if err != nil || len(entries) != 0 {
		t.Fatalf("failed recall left a stage: %v, %v", entries, err)
	}
}

func TestFetchUsesTrustedHashesWhenQuotaProbeIsUnavailable(t *testing.T) {
	source, key, files := fixture(t)
	remote := &localRemote{root: t.TempDir()}
	if err := os.Mkdir(remote.local("/tier2"), 0700); err != nil {
		t.Fatal(err)
	}
	store := newStore("/tier2", func(context.Context) (remoteFS, error) { return remote, nil })
	manifest, err := store.Put(context.Background(), source, key)
	if err != nil {
		t.Fatal(err)
	}
	store.quotaConfig = &sftptransport.Config{QuotaVolumeImage: "/unavailable/volume.ext4"}
	prepared, err := store.Fetch(context.Background(), key, t.TempDir(), manifest.BundleSHA256, testLedger(t, 1))
	if err != nil {
		t.Fatal(err)
	}
	defer prepared.Cleanup()
	for name, want := range files {
		got, err := os.ReadFile(filepath.Join(prepared.Path, filepath.FromSlash(name)))
		if err != nil || string(got) != string(want) {
			t.Fatalf("recalled member differs: %s, %v", name, err)
		}
	}
	if _, err := store.Verify(context.Background(), key, manifest.BundleSHA256); err == nil {
		t.Fatal("verification used an unverified volume")
	}
}

func TestFetchAndDeleteSerializeForRemoteOnlyObject(t *testing.T) {
	source, key, want := fixture(t)
	remoteRoot := t.TempDir()
	if err := os.Mkdir(filepath.Join(remoteRoot, "tier2"), 0700); err != nil {
		t.Fatal(err)
	}
	remote := &localRemote{root: remoteRoot}
	store := newStore("/tier2", func(context.Context) (remoteFS, error) { return remote, nil })
	manifest, err := store.Put(context.Background(), source, key)
	if err != nil {
		t.Fatal(err)
	}

	hold, err := store.lock(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	released := false
	release := func() {
		if !released {
			released = true
			hold()
		}
	}
	defer release()
	type fetchResult struct {
		prepared objectstore.Prepared
		err      error
	}
	fetched := make(chan fetchResult, 1)
	stagingRoot := t.TempDir()
	ledger := testLedger(t, 1)
	go func() {
		prepared, err := store.Fetch(context.Background(), key, stagingRoot, manifest.BundleSHA256, ledger)
		fetched <- fetchResult{prepared: prepared, err: err}
	}()
	deleted := make(chan error, 1)
	go func() {
		deleted <- store.RemoveVerified(context.Background(), key, manifest.BundleSHA256)
	}()
	select {
	case <-fetched:
		t.Fatal("fetch crossed the held object lock")
	case <-deleted:
		t.Fatal("delete crossed the held object lock")
	case <-time.After(20 * time.Millisecond):
	}
	release()
	fetch := <-fetched
	if deleteErr := <-deleted; deleteErr != nil {
		t.Fatalf("verified delete failed: %v", deleteErr)
	}
	if fetch.err == nil {
		defer fetch.prepared.Cleanup()
		for relative, expected := range want {
			got, err := os.ReadFile(filepath.Join(fetch.prepared.Path, filepath.FromSlash(relative)))
			if err != nil || string(got) != string(expected) {
				t.Fatalf("serialized fetch returned incomplete %s: %v", relative, err)
			}
		}
	} else if !errors.Is(fetch.err, os.ErrNotExist) {
		t.Fatalf("fetch/delete race returned unexpected error: %v", fetch.err)
	}
	if _, err := store.Verify(context.Background(), key, manifest.BundleSHA256); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("object remains after serialized delete: %v", err)
	}
}

func TestRemoveVerifiedResumesAfterLostMemberAcknowledgement(t *testing.T) {
	source, key, want := fixture(t)
	remoteRoot := t.TempDir()
	if err := os.Mkdir(filepath.Join(remoteRoot, "tier2"), 0700); err != nil {
		t.Fatal(err)
	}
	remote := &localRemote{root: remoteRoot}
	store := newStore("/tier2", func(context.Context) (remoteFS, error) { return remote, nil })
	manifest, err := store.Put(context.Background(), source, key)
	if err != nil {
		t.Fatal(err)
	}
	objectRoot := store.objectPath(key)
	first := manifest.Files[0]
	remote.loseRemoveAckOn = path.Join(objectRoot, first.Component, first.Filename)
	if err := store.RemoveVerified(context.Background(), key, manifest.BundleSHA256); err == nil {
		t.Fatal("first removal hid the lost acknowledgement")
	}
	if err := store.RemoveVerified(context.Background(), key, manifest.BundleSHA256); err != nil {
		t.Fatalf("retry did not finish partial cleanup: %v", err)
	}
	if _, err := store.Verify(context.Background(), key, manifest.BundleSHA256); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("verify after resumed removal = %v, want not-exist", err)
	}
	for relative, expected := range want {
		got, err := os.ReadFile(filepath.Join(source, filepath.FromSlash(relative)))
		if err != nil || string(got) != string(expected) {
			t.Fatalf("source changed while remote cleanup ran for %s: %v", relative, err)
		}
	}
}

func TestRemoveVerifiedResumesAfterLostManifestAcknowledgement(t *testing.T) {
	source, key, _ := fixture(t)
	remoteRoot := t.TempDir()
	if err := os.Mkdir(filepath.Join(remoteRoot, "tier2"), 0700); err != nil {
		t.Fatal(err)
	}
	remote := &localRemote{root: remoteRoot}
	store := newStore("/tier2", func(context.Context) (remoteFS, error) { return remote, nil })
	manifest, err := store.Put(context.Background(), source, key)
	if err != nil {
		t.Fatal(err)
	}
	remote.loseRemoveAckOn = path.Join(store.objectPath(key), "manifest.json")
	if err := store.RemoveVerified(context.Background(), key, manifest.BundleSHA256); err == nil {
		t.Fatal("first removal hid the lost manifest acknowledgement")
	}
	if err := store.RemoveVerified(context.Background(), key, manifest.BundleSHA256); err != nil {
		t.Fatalf("retry did not remove the empty object directory: %v", err)
	}
	if _, err := remote.Lstat(store.objectPath(key)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("object directory remains after retry: %v", err)
	}
}

func TestRemoveVerifiedResumesAfterLostComponentDirectoryAcknowledgement(t *testing.T) {
	source, key, want := fixture(t)
	remoteRoot := t.TempDir()
	if err := os.Mkdir(filepath.Join(remoteRoot, "tier2"), 0700); err != nil {
		t.Fatal(err)
	}
	remote := &localRemote{root: remoteRoot}
	store := newStore("/tier2", func(context.Context) (remoteFS, error) { return remote, nil })
	manifest, err := store.Put(context.Background(), source, key)
	if err != nil {
		t.Fatal(err)
	}
	objectRoot := store.objectPath(key)
	remote.loseRemoveDirectoryAckOn = path.Join(objectRoot, manifest.Files[0].Component)
	if err := store.RemoveVerified(context.Background(), key, manifest.BundleSHA256); err == nil {
		t.Fatal("first removal hid the lost component-directory acknowledgement")
	}
	if err := store.RemoveVerified(context.Background(), key, manifest.BundleSHA256); err != nil {
		t.Fatalf("retry did not finish partial cleanup: %v", err)
	}
	if _, err := remote.Lstat(objectRoot); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("object directory remains after retry: %v", err)
	}
	for relative, expected := range want {
		got, err := os.ReadFile(filepath.Join(source, filepath.FromSlash(relative)))
		if err != nil || string(got) != string(expected) {
			t.Fatalf("source changed while remote cleanup ran for %s: %v", relative, err)
		}
	}
}

func TestRemoveVerifiedIsIdempotentAfterLostRootDirectoryAcknowledgement(t *testing.T) {
	source, key, want := fixture(t)
	remoteRoot := t.TempDir()
	if err := os.Mkdir(filepath.Join(remoteRoot, "tier2"), 0700); err != nil {
		t.Fatal(err)
	}
	remote := &localRemote{root: remoteRoot}
	store := newStore("/tier2", func(context.Context) (remoteFS, error) { return remote, nil })
	manifest, err := store.Put(context.Background(), source, key)
	if err != nil {
		t.Fatal(err)
	}
	objectRoot := store.objectPath(key)
	remote.loseRemoveDirectoryAckOn = objectRoot
	if err := store.RemoveVerified(context.Background(), key, manifest.BundleSHA256); err == nil {
		t.Fatal("first removal hid the lost root-directory acknowledgement")
	}
	if err := store.RemoveVerified(context.Background(), key, manifest.BundleSHA256); err != nil {
		t.Fatalf("retry after the object was removed: %v", err)
	}
	if _, err := remote.Lstat(objectRoot); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("object directory remains after retry: %v", err)
	}
	for relative, expected := range want {
		got, err := os.ReadFile(filepath.Join(source, filepath.FromSlash(relative)))
		if err != nil || string(got) != string(expected) {
			t.Fatalf("source changed while remote cleanup ran for %s: %v", relative, err)
		}
	}
}

func TestRemoveVerifiedRefusesUnexpectedMemberAfterPartialDelete(t *testing.T) {
	source, key, _ := fixture(t)
	remoteRoot := t.TempDir()
	if err := os.Mkdir(filepath.Join(remoteRoot, "tier2"), 0700); err != nil {
		t.Fatal(err)
	}
	remote := &localRemote{root: remoteRoot}
	store := newStore("/tier2", func(context.Context) (remoteFS, error) { return remote, nil })
	manifest, err := store.Put(context.Background(), source, key)
	if err != nil {
		t.Fatal(err)
	}
	objectRoot := store.objectPath(key)
	first := manifest.Files[0]
	if err := remote.Remove(path.Join(objectRoot, first.Component, first.Filename)); err != nil {
		t.Fatal(err)
	}
	extra := path.Join(objectRoot, first.Component, "unexpected")
	if err := os.WriteFile(remote.local(extra), []byte("unexpected"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := store.RemoveVerified(context.Background(), key, manifest.BundleSHA256); err == nil {
		t.Fatal("partial cleanup removed an object with an unexpected member")
	}
	if _, err := remote.Lstat(extra); err != nil {
		t.Fatalf("unexpected member was removed: %v", err)
	}
}

func TestRemoveVerifiedRefusesChangedMemberAfterPartialDelete(t *testing.T) {
	source, key, _ := fixture(t)
	remoteRoot := t.TempDir()
	if err := os.Mkdir(filepath.Join(remoteRoot, "tier2"), 0700); err != nil {
		t.Fatal(err)
	}
	remote := &localRemote{root: remoteRoot}
	store := newStore("/tier2", func(context.Context) (remoteFS, error) { return remote, nil })
	manifest, err := store.Put(context.Background(), source, key)
	if err != nil {
		t.Fatal(err)
	}
	objectRoot := store.objectPath(key)
	missing := manifest.Files[0]
	changed := manifest.Files[1]
	if err := remote.Remove(path.Join(objectRoot, missing.Component, missing.Filename)); err != nil {
		t.Fatal(err)
	}
	changedPath := path.Join(objectRoot, changed.Component, changed.Filename)
	changedBytes := []byte(strings.Repeat("x", int(changed.RawBytes)))
	if err := os.WriteFile(remote.local(changedPath), changedBytes, 0600); err != nil {
		t.Fatal(err)
	}
	if err := store.RemoveVerified(context.Background(), key, manifest.BundleSHA256); err == nil {
		t.Fatal("partial cleanup removed an object with a changed member")
	}
	if _, err := remote.Lstat(changedPath); err != nil {
		t.Fatalf("changed member was removed: %v", err)
	}
}

func TestVerifyRejectsCorruptRemoteMember(t *testing.T) {
	source, key, _ := fixture(t)
	remoteRoot := t.TempDir()
	if err := os.Mkdir(filepath.Join(remoteRoot, "tier2"), 0700); err != nil {
		t.Fatal(err)
	}
	remote := &localRemote{root: remoteRoot}
	store := newStore("/tier2", func(context.Context) (remoteFS, error) { return remote, nil })
	manifest, err := store.Put(context.Background(), source, key)
	if err != nil {
		t.Fatal(err)
	}
	name := remote.local("/tier2/objects/overworld/r.-1.-1/region/r.-1.-1.mca")
	if err := os.WriteFile(name, []byte("corrupt"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Verify(context.Background(), key, manifest.BundleSHA256); err == nil {
		t.Fatal("verified corrupted remote member")
	}
}

func TestVerifyDistinguishesAbsentObjectFromMissingManifest(t *testing.T) {
	source, key, _ := fixture(t)
	remoteRoot := t.TempDir()
	if err := os.Mkdir(filepath.Join(remoteRoot, "tier2"), 0700); err != nil {
		t.Fatal(err)
	}
	remote := &localRemote{root: remoteRoot}
	store := newStore("/tier2", func(context.Context) (remoteFS, error) { return remote, nil })
	manifest, err := store.Put(context.Background(), source, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(remote.local(path.Join(store.objectPath(key), "manifest.json"))); err != nil {
		t.Fatal(err)
	}
	_, err = store.Verify(context.Background(), key, manifest.BundleSHA256)
	if !errors.Is(err, os.ErrNotExist) || errors.Is(err, objectstore.ErrObjectAbsent) {
		t.Fatalf("missing manifest = %v", err)
	}
	if err := os.RemoveAll(remote.local(store.objectPath(key))); err != nil {
		t.Fatal(err)
	}
	_, err = store.Verify(context.Background(), key, manifest.BundleSHA256)
	if !errors.Is(err, objectstore.ErrObjectAbsent) {
		t.Fatalf("absent object = %v", err)
	}
}

func TestRemoteOperationsRejectSymlinkedParentsAndMissingRoot(t *testing.T) {
	source, key, _ := fixture(t)
	remote := &localRemote{root: t.TempDir()}
	if err := os.Mkdir(remote.local("/tier2"), 0700); err != nil {
		t.Fatal(err)
	}
	store := newStore("/tier2", func(context.Context) (remoteFS, error) { return remote, nil })
	ctx := context.Background()
	manifest, err := store.Put(ctx, source, key)
	if err != nil {
		t.Fatal(err)
	}
	parent := remote.local(path.Join("/tier2/objects", key.Dimension))
	if err := os.Rename(parent, parent+".real"); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(parent+".real", parent); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Verify(ctx, key, manifest.BundleSHA256); err == nil || errors.Is(err, objectstore.ErrObjectAbsent) {
		t.Fatalf("symlink verification = %v", err)
	}
	if _, err := store.Fetch(ctx, key, t.TempDir(), manifest.BundleSHA256, testLedger(t, 1)); err == nil {
		t.Fatal("fetched through a symlink")
	}
	if _, err := store.Put(ctx, source, key); err == nil {
		t.Fatal("published through a symlink")
	}
	if err := store.RemoveVerified(ctx, key, manifest.BundleSHA256); err == nil {
		t.Fatal("removed through a symlink")
	}
	ref := localspace.Reference{Source: "tier2", Dimension: key.Dimension, RegionX: key.RegionX, RegionZ: key.RegionZ, BundleSHA256: manifest.BundleSHA256}
	if lease, err := store.HoldVerified(ctx, ref); err == nil {
		lease.Close()
		t.Fatal("leased through a symlink")
	}
	if err := os.Remove(parent); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(parent+".real", parent); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Verify(ctx, key, manifest.BundleSHA256); err != nil {
		t.Fatalf("original object changed: %v", err)
	}
	if err := os.Rename(remote.local("/tier2"), remote.local("/unavailable")); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Verify(ctx, key, manifest.BundleSHA256); err == nil || errors.Is(err, objectstore.ErrObjectAbsent) {
		t.Fatalf("unavailable store = %v", err)
	}
	if err := store.RemoveVerified(ctx, key, manifest.BundleSHA256); err == nil {
		t.Fatal("unavailable store treated as an absent object")
	}
}

func TestRegionLocksReleaseAfterCancellationAndUse(t *testing.T) {
	store := newStore("/tier2", nil)
	ctx := context.Background()
	for x := int64(0); x < 100; x++ {
		key := index.Key{Dimension: "overworld", RegionX: x}
		unlock, err := store.lock(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := store.lock(cancelled, key); !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled lock = %v", err)
		}
		waiting, stop := context.WithTimeout(ctx, time.Millisecond)
		if _, err := store.lock(waiting, key); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("blocked lock = %v", err)
		}
		stop()
		unlock()
	}
	regionLocks.Lock()
	defer regionLocks.Unlock()
	if len(regionLocks.locks) != 0 {
		t.Fatalf("unused region locks retained: %d", len(regionLocks.locks))
	}
}

func TestFetchPreservesMinimumLocalReserve(t *testing.T) {
	source, key, _ := fixture(t)
	remoteRoot := t.TempDir()
	if err := os.Mkdir(filepath.Join(remoteRoot, "tier2"), 0700); err != nil {
		t.Fatal(err)
	}
	remote := &localRemote{root: remoteRoot}
	store := newStore("/tier2", func(context.Context) (remoteFS, error) { return remote, nil })
	manifest, err := store.Put(context.Background(), source, key)
	if err != nil {
		t.Fatal(err)
	}
	store.minFreeBytes = 100
	if _, err := store.Fetch(context.Background(), key, t.TempDir(), manifest.BundleSHA256, testLedger(t, 99)); err == nil || !strings.Contains(err.Error(), "reserve") {
		t.Fatalf("Fetch error = %v", err)
	}
}

func TestPutPreservesMinimumRemoteReserve(t *testing.T) {
	source, key, _ := fixture(t)
	files, err := bundle.ScanRegion(context.Background(), source, key)
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := makeManifest(key, files)
	if err != nil {
		t.Fatal(err)
	}
	remoteRoot := t.TempDir()
	if err := os.Mkdir(filepath.Join(remoteRoot, "tier2"), 0700); err != nil {
		t.Fatal(err)
	}
	remote := &localRemote{root: remoteRoot, freeBytes: uint64(manifest.RawBytes) + 1000 + UploadHeadroomBytes - 1}
	store := newStore("/tier2", func(context.Context) (remoteFS, error) { return remote, nil })
	store.minFreeBytes = 1000
	if _, err := store.Put(context.Background(), source, key); err == nil || !strings.Contains(err.Error(), "reserve") {
		t.Fatalf("Put error = %v, want reserve block", err)
	}
	remote.freeBytes++
	if _, err := store.Put(context.Background(), source, key); err != nil {
		t.Fatalf("Put with exact reserve = %v", err)
	}
}

type failedUploadRemote struct{ remoteFS }

func (r failedUploadRemote) Create(name string) (remoteFile, error) {
	if path.Base(name) == "manifest.json" {
		return r.remoteFS.Create(name)
	}
	return nil, errors.New("injected upload failure")
}

func TestPutPreservesAndBlocksOnInterruptedStages(t *testing.T) {
	source, key, _ := fixture(t)
	remote := &localRemote{root: t.TempDir()}
	if err := os.Mkdir(remote.local("/tier2"), 0700); err != nil {
		t.Fatal(err)
	}
	fail := true
	store := newStore("/tier2", func(context.Context) (remoteFS, error) {
		if fail {
			return failedUploadRemote{remote}, nil
		}
		return remote, nil
	})
	ctx := context.Background()
	if _, err := store.Put(ctx, source, key); err == nil || !strings.Contains(err.Error(), "upload failure") {
		t.Fatalf("upload error = %v", err)
	}
	staging := remote.local("/tier2/.staging")
	entries, err := os.ReadDir(staging)
	if err != nil || len(entries) != 1 {
		t.Fatalf("retained stage entries = %v, %v", entries, err)
	}
	stage := filepath.Join(staging, entries[0].Name())
	marker := filepath.Join(stage, "partial")
	if err := os.WriteFile(marker, []byte("retained"), 0600); err != nil {
		t.Fatal(err)
	}
	fail = false
	if _, err := store.Put(ctx, source, key); err == nil || !strings.Contains(err.Error(), "staging is not empty") {
		t.Fatalf("retry with retained stage = %v", err)
	}
	if data, err := os.ReadFile(marker); err != nil || string(data) != "retained" {
		t.Fatalf("retained stage changed: %q, %v", data, err)
	}
	if err := store.CheckStaging(ctx); err == nil {
		t.Fatal("startup accepted an interrupted upload")
	}
	if err := os.RemoveAll(stage); err != nil {
		t.Fatal(err)
	}
	if err := store.CheckStaging(ctx); err != nil {
		t.Fatalf("empty staging: %v", err)
	}
	if _, err := store.Put(ctx, source, key); err != nil {
		t.Fatalf("upload after fixture cleanup: %v", err)
	}
}

func TestEnsureRemoteDirsRejectsSymlink(t *testing.T) {
	root := t.TempDir()
	if err := os.Symlink(t.TempDir(), filepath.Join(root, "linked")); err != nil {
		t.Fatal(err)
	}
	remote := &localRemote{root: root}
	if err := ensureRemoteDirs(remote, "/linked/child"); err == nil {
		t.Fatal("accepted symlink in remote root path")
	}
}

func testLedger(t *testing.T, reserve uint64) *localspace.Ledger {
	t.Helper()
	ledger, err := localspace.Open(filepath.Join(testutil.PrivateDir(t), "ledger.db"), reserve)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ledger.Close() })
	return ledger
}
