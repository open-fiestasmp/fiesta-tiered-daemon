package regionfs

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
)

type fakeCatalog struct {
	mu        sync.Mutex
	backing   string
	files     map[string]FileMeta
	content   map[string][]byte
	fail      error
	lookupErr error
	listErr   error
	readyErr  error
	partial   string
	attempts  int
	restores  int
}

func (f *fakeCatalog) PrepareMount(context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.readyErr
}

func (f *fakeCatalog) Lookup(_ context.Context, name string) (FileMeta, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.lookupErr != nil {
		return FileMeta{}, false, f.lookupErr
	}
	meta, ok := f.files[name]
	return meta, ok, nil
}

func (f *fakeCatalog) List(_ context.Context) ([]FileMeta, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.listErr != nil {
		return nil, f.listErr
	}
	result := make([]FileMeta, 0, len(f.files))
	for _, meta := range f.files {
		result = append(result, meta)
	}
	return result, nil
}

func (f *fakeCatalog) Restore(_ context.Context, region string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.attempts++
	if f.fail != nil {
		if f.partial != "" {
			if err := os.WriteFile(filepath.Join(f.backing, f.partial), f.content[f.partial], 0600); err != nil {
				return err
			}
		}
		return f.fail
	}
	f.restores++
	for name, meta := range f.files {
		if meta.Region != region {
			continue
		}
		stage := filepath.Join(f.backing, name+".part")
		if err := os.WriteFile(stage, f.content[name], 0600); err != nil {
			return err
		}
		if err := os.Rename(stage, filepath.Join(f.backing, name)); err != nil {
			return err
		}
		delete(f.files, name)
	}
	return nil
}

func fixture(t *testing.T) (*Root, *fakeCatalog, string) {
	t.Helper()
	backing := t.TempDir()
	content := make([]byte, 8192)
	copy(content, "saved-terrain-region")
	catalog := &fakeCatalog{
		backing: backing,
		files: map[string]FileMeta{
			"r.0.0.mca": {Name: "r.0.0.mca", Region: "overworld/0/0", Size: 8192, Mode: 0644, ModTime: time.Unix(100, 0)},
		},
		content: map[string][]byte{"r.0.0.mca": content},
	}
	root, err := NewRoot(backing, catalog)
	if err != nil {
		t.Fatal(err)
	}
	fs.NewNodeFS(root, &fs.Options{})
	return root, catalog, string(content)
}

func TestNewRootRejectsSymlinkedBackingDirectory(t *testing.T) {
	target := t.TempDir()
	backing := filepath.Join(t.TempDir(), "backing")
	if err := os.Symlink(target, backing); err != nil {
		t.Fatal(err)
	}
	if _, err := NewRoot(backing, &fakeCatalog{}); err == nil {
		t.Fatal("symlinked FUSE backing directory was accepted")
	}
}

func TestRemoteMarkerTakesPrecedenceOverPartialLocalRegion(t *testing.T) {
	root, catalog, expected := fixture(t)
	path := filepath.Join(root.backing, "r.0.0.mca")
	if err := os.WriteFile(path, []byte("partial restore"), 0600); err != nil {
		t.Fatal(err)
	}
	var out fuse.EntryOut
	if _, errno := root.Lookup(context.Background(), "r.0.0.mca", &out); errno != 0 {
		t.Fatalf("lookup failed: %v", errno)
	}
	if out.Attr.Size != 8192 {
		t.Fatalf("lookup exposed partial size %d, want remote size 8192", out.Attr.Size)
	}
	node := lookupFile(t, root, "r.0.0.mca")
	fh, _, errno := node.Open(context.Background(), syscall.O_RDONLY)
	if errno != 0 {
		t.Fatalf("open failed: %v", errno)
	}
	defer fh.(fs.FileReleaser).Release(context.Background())
	fd, ok := fh.(fs.FilePassthroughFder).PassthroughFd()
	if !ok {
		t.Fatal("restored file did not provide a local descriptor")
	}
	got := make([]byte, len(expected))
	if n, err := syscall.Pread(fd, got, 0); err != nil || n != len(got) {
		t.Fatalf("read restored file: n=%d err=%v", n, err)
	}
	if string(got) != expected {
		t.Fatal("partial local data was served instead of the remote copy")
	}
	if catalog.restores != 1 {
		t.Fatalf("restore count = %d, want 1", catalog.restores)
	}
}

func TestFailedRestoreBlocksPartialLocalFileIfIndexThenFails(t *testing.T) {
	root, catalog, _ := fixture(t)
	path := filepath.Join(root.backing, "r.0.0.mca")
	if err := os.WriteFile(path, []byte("partial restore"), 0600); err != nil {
		t.Fatal(err)
	}
	node := lookupFile(t, root, "r.0.0.mca")
	catalog.fail = errors.New("remote unavailable")
	if _, _, errno := node.Open(context.Background(), syscall.O_RDONLY); errno != syscall.EIO {
		t.Fatalf("failed restore open errno = %v, want EIO", errno)
	}
	catalog.fail = nil
	catalog.lookupErr = errors.New("index unavailable")
	if _, _, errno := node.Open(context.Background(), syscall.O_RDONLY); errno != syscall.EIO {
		t.Fatalf("open exposed partial local data after index failure: %v", errno)
	}
}

func TestCreateRestoresRemoteBundleBeforeTruncatingPartialLocalFile(t *testing.T) {
	root, catalog, _ := fixture(t)
	if err := os.WriteFile(filepath.Join(root.backing, "r.0.0.mca"), []byte("partial"), 0600); err != nil {
		t.Fatal(err)
	}
	var out fuse.EntryOut
	_, handle, _, errno := root.Create(context.Background(), "r.0.0.mca", syscall.O_CREAT|syscall.O_TRUNC|syscall.O_WRONLY, 0600, &out)
	if errno != 0 {
		t.Fatalf("create failed: %v", errno)
	}
	defer handle.(fs.FileReleaser).Release(context.Background())
	if catalog.restores != 1 {
		t.Fatalf("restore count = %d, want 1", catalog.restores)
	}
	info, err := os.Stat(filepath.Join(root.backing, "r.0.0.mca"))
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != 0 {
		t.Fatalf("created file size = %d, want 0 after requested truncation", info.Size())
	}
}

func lookupFile(t *testing.T, root *Root, name string) *fileNode {
	t.Helper()
	var out fuse.EntryOut
	inode, errno := root.Lookup(context.Background(), name, &out)
	if errno != 0 {
		t.Fatalf("lookup failed: %v", errno)
	}
	node, ok := inode.Operations().(*fileNode)
	if !ok {
		t.Fatalf("unexpected node type %T", inode.Operations())
	}
	return node
}

func TestRemoteFileLooksPresentAndRestoresBeforeOpen(t *testing.T) {
	root, catalog, expected := fixture(t)
	node := lookupFile(t, root, "r.0.0.mca")
	var out fuse.AttrOut
	if errno := node.Getattr(context.Background(), nil, &out); errno != 0 {
		t.Fatalf("remote getattr failed: %v", errno)
	}
	if out.Attr.Size != 8192 {
		t.Fatalf("virtual size = %d, want 8192", out.Attr.Size)
	}

	fh, _, errno := node.Open(context.Background(), syscall.O_RDONLY)
	if errno != 0 {
		t.Fatalf("remote open failed: %v", errno)
	}
	defer fh.(fs.FileReleaser).Release(context.Background())
	fd, ok := fh.(fs.FilePassthroughFder).PassthroughFd()
	if !ok {
		t.Fatal("restored file did not provide a local descriptor")
	}
	got := make([]byte, len(expected))
	if n, err := syscall.Pread(fd, got, 0); err != nil || n != len(got) {
		t.Fatalf("read restored file: n=%d err=%v", n, err)
	}
	if string(got) != expected {
		t.Fatalf("restored data = %q, want %q", got, expected)
	}
	if catalog.restores != 1 {
		t.Fatalf("restore count = %d, want 1", catalog.restores)
	}
}

func TestRestoreFailureLeavesVirtualFileVisibleAndDoesNotCreateLocalFile(t *testing.T) {
	root, catalog, _ := fixture(t)
	catalog.fail = errors.New("remote unavailable")
	node := lookupFile(t, root, "r.0.0.mca")
	var out fuse.AttrOut
	if errno := node.Getattr(context.Background(), nil, &out); errno != 0 {
		t.Fatalf("virtual getattr failed: %v", errno)
	}
	if _, _, errno := node.Open(context.Background(), syscall.O_RDONLY); errno != syscall.EIO {
		t.Fatalf("open errno = %v, want EIO", errno)
	}
	if _, err := os.Stat(filepath.Join(root.backing, "r.0.0.mca")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed restore left a local replacement file: %v", err)
	}
}

func TestCatalogFailureKeepsRegionFileVisibleAndBlocksOpen(t *testing.T) {
	root, catalog, _ := fixture(t)
	catalog.lookupErr = errors.New("marker index unavailable")
	node := lookupFile(t, root, "r.0.0.mca")
	var out fuse.AttrOut
	if errno := node.Getattr(context.Background(), nil, &out); errno != 0 {
		t.Fatalf("fail-closed getattr failed: %v", errno)
	}
	if out.Attr.Size != 8192 {
		t.Fatalf("fail-closed size = %d, want 8192", out.Attr.Size)
	}
	if _, _, errno := node.Open(context.Background(), syscall.O_RDONLY); errno != syscall.EIO {
		t.Fatalf("open errno = %v, want EIO", errno)
	}
	if _, err := os.Stat(filepath.Join(root.backing, "r.0.0.mca")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("catalog failure created a local replacement file: %v", err)
	}
}

func TestCatalogFailureDoesNotBlockAnExistingLocalRegion(t *testing.T) {
	root, catalog, _ := fixture(t)
	catalog.lookupErr = errors.New("marker index unavailable")
	path := filepath.Join(root.backing, "r.0.0.mca")
	content := []byte("local region remains readable")
	if err := os.WriteFile(path, content, 0600); err != nil {
		t.Fatal(err)
	}
	node := lookupFile(t, root, "r.0.0.mca")
	fh, _, errno := node.Open(context.Background(), syscall.O_RDONLY)
	if errno != 0 {
		t.Fatalf("local open with unavailable index failed: %v", errno)
	}
	defer fh.(fs.FileReleaser).Release(context.Background())
	fd, ok := fh.(fs.FilePassthroughFder).PassthroughFd()
	if !ok {
		t.Fatal("local file did not provide a descriptor")
	}
	got := make([]byte, len(content))
	if n, err := syscall.Pread(fd, got, 0); err != nil || n != len(got) {
		t.Fatalf("read local region: n=%d err=%v", n, err)
	}
	if string(got) != string(content) {
		t.Fatalf("local content = %q, want %q", got, content)
	}
}

func TestSymlinkInBackingDirectoryIsRejected(t *testing.T) {
	root, _, _ := fixture(t)
	outside := filepath.Join(t.TempDir(), "outside.mca")
	if err := os.WriteFile(outside, []byte("private"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root.backing, "r.0.0.mca")); err != nil {
		t.Fatal(err)
	}
	var out fuse.EntryOut
	if _, errno := root.Lookup(context.Background(), "r.0.0.mca", &out); errno != syscall.EOPNOTSUPP {
		t.Fatalf("symlink lookup errno = %v, want EOPNOTSUPP", errno)
	}
}

func TestInvalidNamesCannotEscapeBackingDirectory(t *testing.T) {
	root, _, _ := fixture(t)
	for _, name := range []string{".", "..", "../outside.mca", "nested/r.0.0.mca", "nested\\r.0.0.mca"} {
		var out fuse.EntryOut
		if _, errno := root.Lookup(context.Background(), name, &out); errno != syscall.EINVAL {
			t.Errorf("lookup %q errno = %v, want EINVAL", name, errno)
		}
	}
}

func TestEvictionGateBlocksNewLookups(t *testing.T) {
	root, catalog, _ := fixture(t)
	delete(catalog.files, "r.0.0.mca")
	if err := os.WriteFile(filepath.Join(root.backing, "r.1.0.mca"), []byte("local"), 0600); err != nil {
		t.Fatal(err)
	}
	unlock := root.LockEviction()
	started := make(chan struct{})
	finished := make(chan syscall.Errno, 1)
	go func() {
		close(started)
		var out fuse.EntryOut
		_, errno := root.Lookup(context.Background(), "r.1.0.mca", &out)
		finished <- errno
	}()
	<-started
	select {
	case errno := <-finished:
		unlock()
		t.Fatalf("lookup passed eviction gate: %v", errno)
	case <-time.After(30 * time.Millisecond):
	}
	unlock()
	select {
	case errno := <-finished:
		if errno != 0 {
			t.Fatalf("lookup after unlock failed: %v", errno)
		}
	case <-time.After(time.Second):
		t.Fatal("lookup stayed blocked after eviction gate released")
	}
}

func TestRegionLocksSerializeTerrainAndOversizedChunkFiles(t *testing.T) {
	root, _, _ := fixture(t)
	first := root.lockRegions("r.-1.-1.mca")
	started := make(chan struct{})
	finished := make(chan struct{})
	go func() {
		close(started)
		unlock := root.lockRegions("c.-1.-32.mcc")
		unlock()
		close(finished)
	}()
	<-started
	select {
	case <-finished:
		first()
		t.Fatal("sidecar lock did not wait for its terrain region lock")
	case <-time.After(30 * time.Millisecond):
	}
	first()
	select {
	case <-finished:
	case <-time.After(time.Second):
		t.Fatal("sidecar lock stayed blocked after terrain unlock")
	}
	root.mu.Lock()
	defer root.mu.Unlock()
	if len(root.restore) != 0 {
		t.Fatalf("region lock table retained %d idle entries", len(root.restore))
	}
}

func TestCreateCannotTruncateRemoteFileWhenRestoreFails(t *testing.T) {
	root, catalog, _ := fixture(t)
	catalog.fail = errors.New("remote unavailable")
	var out fuse.EntryOut
	_, _, _, errno := root.Create(context.Background(), "r.0.0.mca", syscall.O_CREAT|syscall.O_TRUNC|syscall.O_WRONLY, 0600, &out)
	if errno != syscall.EIO {
		t.Fatalf("create errno = %v, want EIO", errno)
	}
	if _, err := os.Stat(filepath.Join(root.backing, "r.0.0.mca")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed restore created/truncated a local file: %v", err)
	}
}

func TestUnlinkRestoresRemoteOnlyFileBeforeRemovingIt(t *testing.T) {
	root, catalog, _ := fixture(t)
	if errno := root.Unlink(context.Background(), "r.0.0.mca"); errno != 0 {
		t.Fatalf("unlink errno = %v", errno)
	}
	if catalog.restores != 1 {
		t.Fatalf("restore count = %d, want 1", catalog.restores)
	}
	if _, err := os.Stat(filepath.Join(root.backing, "r.0.0.mca")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unlink left a local file: %v", err)
	}
	catalog.mu.Lock()
	_, stillRemote := catalog.files["r.0.0.mca"]
	catalog.mu.Unlock()
	if stillRemote {
		t.Fatal("remote marker remained after a successful unlink")
	}
}

func TestRemoteOnlyTerrainUnlinkKeepsRestoredSidecarsAndClearsRegionMarkers(t *testing.T) {
	backing := t.TempDir()
	content := map[string][]byte{
		"r.0.0.mca": make([]byte, 8192),
		"c.0.0.mcc": []byte("external chunk data"),
	}
	files := make(map[string]FileMeta, len(content))
	for name, bytes := range content {
		files[name] = FileMeta{Name: name, Region: "overworld/0/0", Size: uint64(len(bytes)), Mode: 0644}
	}
	catalog := &fakeCatalog{backing: backing, files: files, content: map[string][]byte{
		"r.0.0.mca": content["r.0.0.mca"],
		"c.0.0.mcc": content["c.0.0.mcc"],
	}}
	root, err := NewRoot(backing, catalog)
	if err != nil {
		t.Fatal(err)
	}
	fs.NewNodeFS(root, &fs.Options{})
	if errno := root.Unlink(context.Background(), "r.0.0.mca"); errno != 0 {
		t.Fatalf("unlink errno = %v", errno)
	}
	name := "c.0.0.mcc"
	got, err := os.ReadFile(filepath.Join(backing, name))
	if err != nil || string(got) != string(content[name]) {
		t.Fatalf("restored sidecar %s mismatch: err=%v", name, err)
	}
	var out fuse.EntryOut
	if _, errno := root.Lookup(context.Background(), "r.0.0.mca", &out); errno != syscall.ENOENT {
		t.Fatalf("deleted remote terrain lookup errno = %v, want ENOENT", errno)
	}
	catalog.mu.Lock()
	defer catalog.mu.Unlock()
	if len(catalog.files) != 0 {
		t.Fatalf("remote region markers remain after restore: %#v", catalog.files)
	}
}

func TestConcurrentRemoteOnlyUnlinksRestoreRegionOnce(t *testing.T) {
	backing := t.TempDir()
	content := map[string][]byte{
		"r.0.0.mca": make([]byte, 8192),
		"c.0.0.mcc": []byte("external chunk data"),
	}
	files := make(map[string]FileMeta, len(content))
	for name, bytes := range content {
		files[name] = FileMeta{Name: name, Region: "overworld/0/0", Size: uint64(len(bytes)), Mode: 0644}
	}
	catalog := &fakeCatalog{backing: backing, files: files, content: content}
	root, err := NewRoot(backing, catalog)
	if err != nil {
		t.Fatal(err)
	}
	fs.NewNodeFS(root, &fs.Options{})

	start := make(chan struct{})
	results := make(chan syscall.Errno, len(content))
	for _, name := range []string{"r.0.0.mca", "c.0.0.mcc"} {
		go func(name string) {
			<-start
			results <- root.Unlink(context.Background(), name)
		}(name)
	}
	close(start)
	for range content {
		if errno := <-results; errno != 0 {
			t.Fatalf("concurrent unlink failed: %v", errno)
		}
	}

	if catalog.restores != 1 {
		t.Fatalf("restore count = %d, want one region restore", catalog.restores)
	}
	for name := range content {
		if _, err := os.Lstat(filepath.Join(backing, name)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("requested file %s remains after unlink: %v", name, err)
		}
	}
	catalog.mu.Lock()
	defer catalog.mu.Unlock()
	if len(catalog.files) != 0 {
		t.Fatalf("remote markers remain after concurrent unlink: %#v", catalog.files)
	}
}

func TestConcurrentRemoteOnlyUnlinksKeepMarkersWhenPartialRestoreFails(t *testing.T) {
	backing := t.TempDir()
	content := map[string][]byte{
		"r.0.0.mca": make([]byte, 8192),
		"c.0.0.mcc": []byte("external chunk data"),
	}
	files := make(map[string]FileMeta, len(content))
	for name, bytes := range content {
		files[name] = FileMeta{Name: name, Region: "overworld/0/0", Size: uint64(len(bytes)), Mode: 0644}
	}
	catalog := &fakeCatalog{
		backing: backing,
		files:   files,
		content: content,
		fail:    errors.New("remote interrupted during restore"),
		partial: "r.0.0.mca",
	}
	root, err := NewRoot(backing, catalog)
	if err != nil {
		t.Fatal(err)
	}
	fs.NewNodeFS(root, &fs.Options{})

	start := make(chan struct{})
	results := make(chan syscall.Errno, len(content))
	for _, name := range []string{"r.0.0.mca", "c.0.0.mcc"} {
		go func(name string) {
			<-start
			results <- root.Unlink(context.Background(), name)
		}(name)
	}
	close(start)
	for range content {
		if errno := <-results; errno != syscall.EIO {
			t.Fatalf("concurrent unlink errno = %v, want EIO", errno)
		}
	}

	if !root.isBlocked("r.0.0.mca") || !root.isBlocked("c.0.0.mcc") {
		t.Fatal("region was not kept blocked after partial restore failure")
	}
	partial, err := os.ReadFile(filepath.Join(backing, "r.0.0.mca"))
	if err != nil || string(partial) != string(content["r.0.0.mca"]) {
		t.Fatalf("partial restore file was removed or changed: err=%v", err)
	}
	if _, err := os.Lstat(filepath.Join(backing, "c.0.0.mcc")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed restore created or deleted the sidecar: %v", err)
	}

	var out fuse.EntryOut
	if _, errno := root.Lookup(context.Background(), "r.0.0.mca", &out); errno != 0 {
		t.Fatalf("lookup should keep the remote entry visible: %v", errno)
	}
	if out.Attr.Size != uint64(len(content["r.0.0.mca"])) {
		t.Fatalf("lookup exposed partial local size %d", out.Attr.Size)
	}
	node := lookupFile(t, root, "r.0.0.mca")
	if _, _, errno := node.Open(context.Background(), syscall.O_RDONLY); errno != syscall.EIO {
		t.Fatalf("open exposed partial local data after failed restore: %v", errno)
	}

	catalog.mu.Lock()
	defer catalog.mu.Unlock()
	if len(catalog.files) != len(content) {
		t.Fatalf("remote markers changed after failed concurrent unlinks: %#v", catalog.files)
	}
	wantAttempts := len(content) + 1 // The final Open also retries the blocked restore.
	if catalog.attempts != wantAttempts {
		t.Fatalf("restore attempts = %d, want %d", catalog.attempts, wantAttempts)
	}
}

func TestUnlinkPreservesRemoteOnlyFileWhenRestoreFails(t *testing.T) {
	root, catalog, _ := fixture(t)
	catalog.fail = errors.New("remote unavailable")
	if errno := root.Unlink(context.Background(), "r.0.0.mca"); errno != syscall.EIO {
		t.Fatalf("unlink errno = %v, want EIO", errno)
	}
	if _, err := os.Stat(filepath.Join(root.backing, "r.0.0.mca")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed restore created a local file: %v", err)
	}
	catalog.mu.Lock()
	_, stillRemote := catalog.files["r.0.0.mca"]
	catalog.mu.Unlock()
	if !stillRemote {
		t.Fatal("remote marker was removed after failed restore")
	}
}

func TestCatalogFailureKeepsLocalDirectoryEntriesVisible(t *testing.T) {
	root, catalog, _ := fixture(t)
	catalog.listErr = errors.New("marker index unavailable")
	localName := "r.2.3.mca"
	if err := os.WriteFile(filepath.Join(root.backing, localName), []byte("local"), 0600); err != nil {
		t.Fatal(err)
	}
	stream, errno := root.Readdir(context.Background())
	if errno != 0 {
		t.Fatalf("local readdir with unavailable index failed: %v", errno)
	}
	defer stream.Close()
	found := false
	for stream.HasNext() {
		entry, errno := stream.Next()
		if errno != 0 {
			t.Fatal(errno)
		}
		if entry.Name == localName {
			found = true
		}
	}
	if !found {
		t.Fatal("local region file disappeared from directory listing")
	}
}

func TestMissingUnmarkedFileRemainsMissing(t *testing.T) {
	root, _, _ := fixture(t)
	root.catalog = &fakeCatalog{backing: root.backing, files: map[string]FileMeta{}}
	var out fuse.EntryOut
	if _, errno := root.Lookup(context.Background(), "r.1.0.mca", &out); errno != syscall.ENOENT {
		t.Fatalf("lookup errno = %v, want ENOENT", errno)
	}
}

func TestFuseMountKeepsRemotePathVisibleUntilRestore(t *testing.T) {
	backing := t.TempDir()
	content := make([]byte, 8192)
	copy(content, "saved-terrain-region")
	catalog := &fakeCatalog{
		backing: backing,
		files: map[string]FileMeta{
			"r.0.0.mca": {Name: "r.0.0.mca", Region: "overworld/0/0", Size: 8192, Mode: 0644, ModTime: time.Unix(100, 0)},
		},
		content: map[string][]byte{"r.0.0.mca": content},
	}
	root, err := NewRoot(backing, catalog)
	if err != nil {
		t.Fatal(err)
	}
	mountpoint := t.TempDir()
	server, err := Mount(mountpoint, root)
	if err != nil {
		t.Skipf("FUSE mount unavailable: %v", err)
	}
	defer func() {
		if err := server.Unmount(); err != nil {
			t.Errorf("unmount FUSE test: %v", err)
		}
		server.Wait()
	}()

	path := filepath.Join(mountpoint, "r.0.0.mca")
	stat, err := os.Stat(path)
	if err != nil {
		t.Fatalf("remote marker did not keep path visible: %v", err)
	}
	if stat.Size() != 8192 {
		t.Fatalf("visible remote size = %d, want 8192", stat.Size())
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("remote file open/restore failed: %v", err)
	}
	if string(got) != string(content) {
		t.Fatal("mounted read did not return the complete saved region")
	}
	if catalog.restores != 1 {
		t.Fatalf("restore count = %d, want 1", catalog.restores)
	}
}

func TestMountFailsBeforeExposeWhenStartupRecoveryIsNotReady(t *testing.T) {
	root, catalog, _ := fixture(t)
	catalog.readyErr = errors.New("pending restore reconciliation")
	server, err := Mount(t.TempDir(), root)
	if err == nil || server != nil {
		t.Fatalf("mount server=%v error=%v, want preflight failure", server, err)
	}
}
