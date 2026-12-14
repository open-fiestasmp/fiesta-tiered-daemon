package sftpstore

import (
	"context"
	"encoding/binary"
	"errors"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
)

type localRemote struct {
	root      string
	freeBytes uint64
}

type countingRemote struct {
	*localRemote
	readBytes int64
}

type countingRemoteFile struct {
	remoteFile
	remote *countingRemote
}

type memberStatCountingRemote struct {
	*localRemote
	memberLstats atomic.Int32
	memberStats  atomic.Int32
}

type memberStatCountingFile struct {
	remoteFile
	stats *atomic.Int32
}

type concurrentRemote struct {
	*localRemote
	active atomic.Int32
	max    atomic.Int32
}

type concurrentRemoteFile struct {
	remoteFile
	remote *concurrentRemote
	closed atomic.Bool
}

type failUploadRemote struct{ *localRemote }

type failWriteRemoteFile struct{ remoteFile }

type interruptedReadRemote struct {
	*localRemote
	interrupt atomic.Bool
}

type interruptedRemoteFile struct {
	remoteFile
	remaining int
}

type fetchBlockingRemote struct {
	*localRemote
	blocked atomic.Bool
	started atomic.Bool
	entered chan struct{}
	release chan struct{}
}

func (r *concurrentRemote) Create(name string) (remoteFile, error) {
	file, err := r.localRemote.Create(name)
	if err != nil {
		return nil, err
	}
	active := r.active.Add(1)
	for max := r.max.Load(); active > max; max = r.max.Load() {
		if r.max.CompareAndSwap(max, active) {
			break
		}
	}
	return &concurrentRemoteFile{remoteFile: file, remote: r}, nil
}

func (f *concurrentRemoteFile) Write(data []byte) (int, error) {
	time.Sleep(20 * time.Millisecond)
	return f.remoteFile.Write(data)
}

func (f *concurrentRemoteFile) Close() error {
	err := f.remoteFile.Close()
	if f.closed.CompareAndSwap(false, true) {
		f.remote.active.Add(-1)
	}
	return err
}

func (r *failUploadRemote) Create(name string) (remoteFile, error) {
	file, err := r.localRemote.Create(name)
	if err != nil {
		return nil, err
	}
	if strings.HasSuffix(name, ".mca") {
		return &failWriteRemoteFile{remoteFile: file}, nil
	}
	return file, nil
}

func (f *failWriteRemoteFile) Write([]byte) (int, error) {
	return 0, errors.New("injected upload failure")
}

func (r *interruptedReadRemote) Open(name string) (remoteFile, error) {
	file, err := r.localRemote.Open(name)
	if err != nil || !isBundleMember(name) || !r.interrupt.CompareAndSwap(true, false) {
		return file, err
	}
	return &interruptedRemoteFile{remoteFile: file, remaining: 1024}, nil
}

func (f *interruptedRemoteFile) Read(data []byte) (int, error) {
	if f.remaining <= 0 {
		return 0, errors.New("injected remote outage")
	}
	if len(data) > f.remaining {
		data = data[:f.remaining]
	}
	n, err := f.remoteFile.Read(data)
	f.remaining -= n
	if f.remaining == 0 && err == nil {
		return n, errors.New("injected remote outage")
	}
	return n, err
}

func (r *fetchBlockingRemote) Open(name string) (remoteFile, error) {
	if r.blocked.Load() && isBundleMember(name) && r.started.CompareAndSwap(false, true) {
		close(r.entered)
		<-r.release
	}
	return r.localRemote.Open(name)
}

func (r *countingRemote) Open(name string) (remoteFile, error) {
	file, err := r.localRemote.Open(name)
	if err != nil {
		return nil, err
	}
	if strings.HasSuffix(name, "/manifest.json") {
		return file, nil
	}
	return &countingRemoteFile{remoteFile: file, remote: r}, nil
}

func (f *countingRemoteFile) Read(data []byte) (int, error) {
	n, err := f.remoteFile.Read(data)
	f.remote.readBytes += int64(n)
	return n, err
}

func (r *memberStatCountingRemote) Lstat(name string) (os.FileInfo, error) {
	if isBundleMember(name) {
		r.memberLstats.Add(1)
	}
	return r.localRemote.Lstat(name)
}

func (r *memberStatCountingRemote) Open(name string) (remoteFile, error) {
	file, err := r.localRemote.Open(name)
	if err != nil || !isBundleMember(name) {
		return file, err
	}
	return &memberStatCountingFile{remoteFile: file, stats: &r.memberStats}, nil
}

func (f *memberStatCountingFile) Stat() (os.FileInfo, error) {
	f.stats.Add(1)
	return f.remoteFile.Stat()
}

func isBundleMember(name string) bool {
	return strings.HasSuffix(name, ".mca") || strings.HasSuffix(name, ".mcc")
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
func (r *localRemote) Remove(name string) error          { return os.Remove(r.local(name)) }
func (r *localRemote) RemoveDirectory(name string) error { return os.Remove(r.local(name)) }
func (r *localRemote) RemoveAll(name string) error       { return os.RemoveAll(r.local(name)) }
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
	prepared, err := store.Fetch(context.Background(), key, t.TempDir(), manifest.BundleSHA256)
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

func TestVerifyAndFetchUseListedMemberMetadataAndOneFinalStat(t *testing.T) {
	source, key, want := fixture(t)
	remoteRoot := t.TempDir()
	if err := os.Mkdir(filepath.Join(remoteRoot, "tier2"), 0700); err != nil {
		t.Fatal(err)
	}
	remote := &memberStatCountingRemote{localRemote: &localRemote{root: remoteRoot}}
	store := newStore("/tier2", func(context.Context) (remoteFS, error) { return remote, nil })

	manifest, err := store.Put(context.Background(), source, key)
	if err != nil {
		t.Fatal(err)
	}
	remote.memberLstats.Store(0)
	remote.memberStats.Store(0)
	if _, err := store.Verify(context.Background(), key, manifest.BundleSHA256); err != nil {
		t.Fatal(err)
	}
	if got := remote.memberLstats.Load(); got != 0 {
		t.Fatalf("verify performed %d per-member Lstat calls, want 0", got)
	}
	if got := remote.memberStats.Load(); got != int32(len(want)) {
		t.Fatalf("verify performed %d per-member Stat calls, want %d", got, len(want))
	}

	remote.memberLstats.Store(0)
	remote.memberStats.Store(0)
	prepared, err := store.Fetch(context.Background(), key, t.TempDir(), manifest.BundleSHA256)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = prepared.Cleanup() })
	if got := remote.memberLstats.Load(); got != 0 {
		t.Fatalf("fetch performed %d per-member Lstat calls, want 0", got)
	}
	if got := remote.memberStats.Load(); got != int32(len(want)) {
		t.Fatalf("fetch performed %d per-member Stat calls, want %d", got, len(want))
	}
}

func TestPutUploadsMembersConcurrently(t *testing.T) {
	source, key, _ := fixture(t)
	remoteRoot := t.TempDir()
	if err := os.Mkdir(filepath.Join(remoteRoot, "tier2"), 0700); err != nil {
		t.Fatal(err)
	}
	remote := &concurrentRemote{localRemote: &localRemote{root: remoteRoot}}
	store := newStore("/tier2", func(context.Context) (remoteFS, error) { return remote, nil })
	if _, err := store.Put(context.Background(), source, key); err != nil {
		t.Fatal(err)
	}
	if got := remote.max.Load(); got < 2 {
		t.Fatalf("maximum concurrent remote files = %d, want at least 2", got)
	}
}

func TestPutCleansStageAfterConcurrentUploadFailure(t *testing.T) {
	source, key, _ := fixture(t)
	remoteRoot := t.TempDir()
	if err := os.Mkdir(filepath.Join(remoteRoot, "tier2"), 0700); err != nil {
		t.Fatal(err)
	}
	remote := &failUploadRemote{localRemote: &localRemote{root: remoteRoot}}
	store := newStore("/tier2", func(context.Context) (remoteFS, error) { return remote, nil })
	if _, err := store.Put(context.Background(), source, key); err == nil {
		t.Fatal("Put succeeded after an injected upload failure")
	}
	entries, err := os.ReadDir(filepath.Join(remoteRoot, "tier2", ".staging"))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("failed Put left staged uploads: %#v", entries)
	}
}

func TestFetchReadsEachRemoteMemberOnce(t *testing.T) {
	source, key, _ := fixture(t)
	remoteRoot := t.TempDir()
	if err := os.Mkdir(filepath.Join(remoteRoot, "tier2"), 0700); err != nil {
		t.Fatal(err)
	}
	remote := &countingRemote{localRemote: &localRemote{root: remoteRoot}}
	store := newStore("/tier2", func(context.Context) (remoteFS, error) { return remote, nil })
	manifest, err := store.Put(context.Background(), source, key)
	if err != nil {
		t.Fatal(err)
	}
	remote.readBytes = 0
	prepared, err := store.Fetch(context.Background(), key, t.TempDir(), manifest.BundleSHA256)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = prepared.Cleanup() })
	if remote.readBytes != manifest.RawBytes {
		t.Fatalf("Fetch read %d remote member bytes, want one pass of %d", remote.readBytes, manifest.RawBytes)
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

func TestFetchRejectsCorruptRemoteMember(t *testing.T) {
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
	store.minFreeBytes = 100
	store.freeBytes = func(string) (uint64, error) {
		return uint64(manifest.RawBytes + store.minFreeBytes + int64(fetchHeadroomBytes)), nil
	}
	name := remote.local("/tier2/objects/overworld/r.-1.-1/region/r.-1.-1.mca")
	corrupt, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	corrupt[0] ^= 0xff
	if err := os.WriteFile(name, corrupt, 0600); err != nil {
		t.Fatal(err)
	}
	staging := t.TempDir()
	if _, err := store.Fetch(context.Background(), key, staging, manifest.BundleSHA256); err == nil {
		t.Fatal("fetched corrupted remote member")
	}
	entries, err := os.ReadDir(staging)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("failed fetch left staging entries: %#v", entries)
	}
	if err := os.WriteFile(name, want["region/r.-1.-1.mca"], 0600); err != nil {
		t.Fatal(err)
	}
	prepared, err := store.Fetch(context.Background(), key, staging, manifest.BundleSHA256)
	if err != nil {
		t.Fatalf("fetch after repairing the remote member: %v", err)
	}
	if err := prepared.Cleanup(); err != nil {
		t.Fatal(err)
	}
}

func TestFetchCleansPartialStageAndRetriesAfterRemoteOutage(t *testing.T) {
	source, key, _ := fixture(t)
	remoteRoot := t.TempDir()
	if err := os.Mkdir(filepath.Join(remoteRoot, "tier2"), 0700); err != nil {
		t.Fatal(err)
	}
	remote := &interruptedReadRemote{localRemote: &localRemote{root: remoteRoot}}
	store := newStore("/tier2", func(context.Context) (remoteFS, error) { return remote, nil })
	manifest, err := store.Put(context.Background(), source, key)
	if err != nil {
		t.Fatal(err)
	}
	store.minFreeBytes = 100
	store.freeBytes = func(string) (uint64, error) {
		return uint64(manifest.RawBytes + store.minFreeBytes + int64(fetchHeadroomBytes)), nil
	}
	staging := t.TempDir()
	remote.interrupt.Store(true)
	if _, err := store.Fetch(context.Background(), key, staging, manifest.BundleSHA256); err == nil || !strings.Contains(err.Error(), "injected remote outage") {
		t.Fatalf("fetch during injected outage = %v", err)
	}
	entries, err := os.ReadDir(staging)
	if err != nil || len(entries) != 0 {
		t.Fatalf("interrupted fetch left staged data: entries=%v err=%v", entries, err)
	}
	prepared, err := store.Fetch(context.Background(), key, staging, manifest.BundleSHA256)
	if err != nil {
		t.Fatalf("fetch after outage cleared: %v", err)
	}
	if err := prepared.Cleanup(); err != nil {
		t.Fatal(err)
	}
}

func TestFetchRejectsSymlinkRemoteMember(t *testing.T) {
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
	name := remote.local("/tier2/objects/overworld/r.-1.-1/region/r.-1.-1.mca")
	if err := os.Remove(name); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(t.TempDir(), "outside.mca")
	if err := os.WriteFile(target, want["region/r.-1.-1.mca"], 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, name); err != nil {
		t.Fatal(err)
	}
	staging := t.TempDir()
	if _, err := store.Fetch(context.Background(), key, staging, manifest.BundleSHA256); err == nil {
		t.Fatal("fetched symlinked remote member")
	}
	entries, err := os.ReadDir(staging)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("failed fetch left staging entries: %#v", entries)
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
	store.freeBytes = func(string) (uint64, error) { return uint64(manifest.RawBytes + 99), nil }
	if _, err := store.Fetch(context.Background(), key, t.TempDir(), manifest.BundleSHA256); err == nil || !strings.Contains(err.Error(), "reserve") {
		t.Fatalf("Fetch error = %v", err)
	}
}

func TestFetchReservesSpaceAcrossConcurrentRegions(t *testing.T) {
	source, key, _ := fixture(t)
	remoteRoot := t.TempDir()
	if err := os.Mkdir(filepath.Join(remoteRoot, "tier2"), 0700); err != nil {
		t.Fatal(err)
	}
	remote := &fetchBlockingRemote{
		localRemote: &localRemote{root: remoteRoot},
		entered:     make(chan struct{}),
		release:     make(chan struct{}),
	}
	store := newStore("/tier2", func(context.Context) (remoteFS, error) { return remote, nil })
	first, err := store.Put(context.Background(), source, key)
	if err != nil {
		t.Fatal(err)
	}
	secondKey := key
	secondKey.Dimension = "nether"
	second, err := store.Put(context.Background(), source, secondKey)
	if err != nil {
		t.Fatal(err)
	}

	store.minFreeBytes = 100
	var freeChecks atomic.Int32
	store.freeBytes = func(string) (uint64, error) {
		freeChecks.Add(1)
		return uint64(first.RawBytes + store.minFreeBytes + int64(fetchHeadroomBytes)), nil
	}
	remote.blocked.Store(true)

	type fetchResult struct {
		prepared objectstore.Prepared
		err      error
	}
	firstDone := make(chan fetchResult, 1)
	firstStaging := t.TempDir()
	go func() {
		prepared, err := store.Fetch(context.Background(), key, firstStaging, first.BundleSHA256)
		firstDone <- fetchResult{prepared: prepared, err: err}
	}()
	select {
	case <-remote.entered:
	case <-time.After(time.Second):
		t.Fatal("first fetch did not reach the blocked member read")
	}

	secondDone := make(chan error, 1)
	secondStaging := t.TempDir()
	go func() {
		_, err := store.Fetch(context.Background(), secondKey, secondStaging, second.BundleSHA256)
		secondDone <- err
	}()
	secondErr := <-secondDone
	if secondErr == nil || !strings.Contains(secondErr.Error(), "reserve") {
		t.Fatalf("second fetch error = %v, want aggregate local reserve rejection", secondErr)
	}
	if got := freeChecks.Load(); got != 2 {
		t.Fatalf("reserve checks = %d, want both concurrent fetches to check", got)
	}

	close(remote.release)
	firstResult := <-firstDone
	if firstResult.err != nil {
		t.Fatal(firstResult.err)
	}
	defer firstResult.prepared.Cleanup()
	if entries, err := os.ReadDir(secondStaging); err != nil || len(entries) != 0 {
		t.Fatalf("rejected fetch left staging data: entries=%v err=%v", entries, err)
	}
}

func TestFetchAllowsConcurrentRegionsWithinReserve(t *testing.T) {
	source, key, _ := fixture(t)
	remoteRoot := t.TempDir()
	if err := os.Mkdir(filepath.Join(remoteRoot, "tier2"), 0700); err != nil {
		t.Fatal(err)
	}
	remote := &fetchBlockingRemote{
		localRemote: &localRemote{root: remoteRoot},
		entered:     make(chan struct{}),
		release:     make(chan struct{}),
	}
	store := newStore("/tier2", func(context.Context) (remoteFS, error) { return remote, nil })
	first, err := store.Put(context.Background(), source, key)
	if err != nil {
		t.Fatal(err)
	}
	secondKey := key
	secondKey.Dimension = "nether"
	second, err := store.Put(context.Background(), source, secondKey)
	if err != nil {
		t.Fatal(err)
	}
	store.minFreeBytes = 100
	var freeChecks atomic.Int32
	store.freeBytes = func(string) (uint64, error) {
		freeChecks.Add(1)
		return uint64(2*first.RawBytes + 2*store.minFreeBytes + 2*int64(fetchHeadroomBytes)), nil
	}
	remote.blocked.Store(true)

	type fetchResult struct {
		prepared objectstore.Prepared
		err      error
	}
	firstDone := make(chan fetchResult, 1)
	firstStaging := t.TempDir()
	go func() {
		prepared, err := store.Fetch(context.Background(), key, firstStaging, first.BundleSHA256)
		firstDone <- fetchResult{prepared: prepared, err: err}
	}()
	select {
	case <-remote.entered:
	case <-time.After(time.Second):
		t.Fatal("first fetch did not reach the blocked member read")
	}

	secondDone := make(chan fetchResult, 1)
	secondStaging := t.TempDir()
	go func() {
		prepared, err := store.Fetch(context.Background(), secondKey, secondStaging, second.BundleSHA256)
		secondDone <- fetchResult{prepared: prepared, err: err}
	}()
	var secondResult fetchResult
	select {
	case secondResult = <-secondDone:
	case <-time.After(time.Second):
		close(remote.release)
		<-firstDone
		t.Fatal("second fetch did not proceed while the first remote read was blocked")
	}
	if secondResult.err != nil {
		close(remote.release)
		<-firstDone
		t.Fatal(secondResult.err)
	}
	if err := secondResult.prepared.Cleanup(); err != nil {
		t.Fatal(err)
	}

	close(remote.release)
	firstResult := <-firstDone
	if firstResult.err != nil {
		t.Fatal(firstResult.err)
	}
	if err := firstResult.prepared.Cleanup(); err != nil {
		t.Fatal(err)
	}
	if got := freeChecks.Load(); got != 2 {
		t.Fatalf("reserve checks = %d, want 2", got)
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
	remote := &localRemote{root: remoteRoot, freeBytes: uint64(manifest.RawBytes) + 1000 + uploadHeadroomBytes - 1}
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
