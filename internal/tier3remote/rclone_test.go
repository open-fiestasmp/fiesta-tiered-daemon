package tier3remote

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/tier3archive"
)

type fakeRunner struct {
	objects      map[string][]byte
	otherUsage   int64
	corruptReads bool
	extraNames   []string
	sizeless     int64
	raceTarget   string
	calls        int
}

func (f *fakeRunner) Run(_ context.Context, args []string, stdout io.Writer) error {
	f.calls++
	commandAt := -1
	for i, arg := range args {
		switch arg {
		case "mkdir", "lsjson", "copyto", "moveto", "deletefile", "cat", "size", "about":
			commandAt = i
		}
		if commandAt >= 0 {
			break
		}
	}
	if commandAt < 0 {
		return errors.New("unknown command")
	}
	command := args[commandAt]
	operands := args[commandAt+1:]
	withoutFlags := make([]string, 0, len(operands))
	for _, arg := range operands {
		if !strings.HasPrefix(arg, "--") {
			withoutFlags = append(withoutFlags, arg)
		}
	}
	switch command {
	case "mkdir":
		return nil
	case "lsjson":
		if len(withoutFlags) != 1 {
			return errors.New("bad lsjson operands")
		}
		prefix := withoutFlags[0] + "/"
		var files []remoteFile
		for name, data := range f.objects {
			if strings.HasPrefix(name, prefix) {
				relative := strings.TrimPrefix(name, prefix)
				if !strings.Contains(relative, "/") {
					files = append(files, remoteFile{Name: relative, Size: int64(len(data))})
				}
			}
		}
		for _, name := range f.extraNames {
			files = append(files, remoteFile{Name: name})
		}
		return json.NewEncoder(stdout).Encode(files)
	case "copyto":
		if len(withoutFlags) != 2 {
			return fmt.Errorf("copyto operands: %v", withoutFlags)
		}
		if strings.HasPrefix(withoutFlags[0], "gdrive:") {
			data, ok := f.objects[withoutFlags[0]]
			if !ok {
				return os.ErrNotExist
			}
			return os.WriteFile(withoutFlags[1], data, 0600)
		}
		data, err := os.ReadFile(withoutFlags[0])
		if err != nil {
			return err
		}
		f.objects[withoutFlags[1]] = data
		if f.raceTarget != "" {
			f.objects[f.raceTarget] = append([]byte(nil), data...)
		}
	case "moveto":
		if len(withoutFlags) != 2 {
			return errors.New("bad moveto operands")
		}
		data, ok := f.objects[withoutFlags[0]]
		if !ok {
			return os.ErrNotExist
		}
		if _, exists := f.objects[withoutFlags[1]]; exists {
			for _, arg := range operands {
				if arg == "--ignore-existing" {
					return nil
				}
			}
		}
		f.objects[withoutFlags[1]] = append([]byte(nil), data...)
		delete(f.objects, withoutFlags[0])
	case "deletefile":
		if len(withoutFlags) != 1 {
			return errors.New("bad deletefile operands")
		}
		if _, ok := f.objects[withoutFlags[0]]; !ok {
			return os.ErrNotExist
		}
		delete(f.objects, withoutFlags[0])
	case "cat":
		if len(withoutFlags) != 1 {
			return errors.New("bad cat operands")
		}
		data, ok := f.objects[withoutFlags[0]]
		if !ok {
			return os.ErrNotExist
		}
		if f.corruptReads {
			data = append(append([]byte(nil), data...), 'x')
		}
		_, err := stdout.Write(data)
		return err
	case "size":
		var total int64
		for name, data := range f.objects {
			if strings.HasPrefix(name, withoutFlags[0]+"/") {
				total += int64(len(data))
			}
		}
		return json.NewEncoder(stdout).Encode(map[string]any{"bytes": total, "count": len(f.objects), "sizeless": f.sizeless})
	case "about":
		var remoteBytes int64
		for _, data := range f.objects {
			remoteBytes += int64(len(data))
		}
		accountBytes := remoteBytes + f.otherUsage
		return json.NewEncoder(stdout).Encode(map[string]any{"used": remoteBytes, "trashed": int64(0), "other": f.otherUsage, "free": int64(3_000_000_000_000) - accountBytes, "total": int64(3_000_000_000_000)})
	}
	return nil
}

func TestDisabledStoreNeverCallsRunner(t *testing.T) {
	runner := &fakeRunner{objects: map[string][]byte{}}
	store, err := NewWithRunner(Config{}, runner)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.MeasureUsage(context.Background()); !errors.Is(err, ErrDisabled) {
		t.Fatalf("MeasureUsage error = %v", err)
	}
	if _, err := store.Put(context.Background(), testKey(), testArchive(t)); !errors.Is(err, ErrDisabled) {
		t.Fatalf("Put error = %v", err)
	}
	if _, err := store.Fetch(context.Background(), Reference{}, t.TempDir()); !errors.Is(err, ErrDisabled) {
		t.Fatalf("Fetch error = %v", err)
	}
	if runner.calls != 0 {
		t.Fatalf("disabled store made %d remote calls", runner.calls)
	}
}

func TestPutVerifiesRemoteArchiveAndKeepsWarmSource(t *testing.T) {
	store, runner := testStore(t)
	archive := testArchive(t)
	ref, err := store.Put(context.Background(), testKey(), archive)
	if err != nil {
		t.Fatal(err)
	}
	if ref.RemotePath != store.objectPath(testKey(), archive.CompressedHash) || ref.ArchiveBytes != archive.CompressedSize {
		t.Fatalf("unexpected reference: %+v", ref)
	}
	if _, err := os.Stat(archive.Path); err != nil {
		t.Fatalf("Put removed the authoritative warm archive: %v", err)
	}
	for name := range runner.objects {
		if strings.HasPrefix(name, "gdrive:fiesta-tier3/.staging/") {
			t.Fatalf("published staging object remains at %s", name)
		}
	}
	if got := string(runner.objects[ref.RemotePath]); got != "verified region archive" {
		t.Fatalf("remote archive = %q", got)
	}
}

func TestPutCleansOwnStageAfterConcurrentContentAddressedPublish(t *testing.T) {
	store, runner := testStore(t)
	archive := testArchive(t)
	runner.raceTarget = store.objectPath(testKey(), archive.CompressedHash)
	if _, err := store.Put(context.Background(), testKey(), archive); err != nil {
		t.Fatal(err)
	}
	for name := range runner.objects {
		if strings.HasPrefix(name, "gdrive:fiesta-tier3/.staging/") {
			t.Fatalf("our staging object survived the winning concurrent publish: %s", name)
		}
	}
}

func TestPutFailsClosedWhenRemoteReadbackDiffers(t *testing.T) {
	store, runner := testStore(t)
	archive := testArchive(t)
	runner.corruptReads = true
	if _, err := store.Put(context.Background(), testKey(), archive); err == nil {
		t.Fatal("Put accepted a corrupt remote readback")
	}
	if _, err := os.Stat(archive.Path); err != nil {
		t.Fatalf("failed upload removed the warm source: %v", err)
	}
}

func TestFetchValidatesArchiveAndReturnsPrivateTemporaryFile(t *testing.T) {
	store, runner := testStore(t)
	archive := testArchive(t)
	ref, err := store.Put(context.Background(), testKey(), archive)
	if err != nil {
		t.Fatal(err)
	}
	stagingDir := t.TempDir()
	if err := os.Chmod(stagingDir, 0700); err != nil {
		t.Fatal(err)
	}
	fetched, err := store.Fetch(context.Background(), ref, stagingDir)
	if err != nil {
		t.Fatal(err)
	}
	defer fetched.Cleanup()
	info, err := os.Stat(fetched.Path())
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0600 {
		t.Fatalf("fetched mode = %o, want 600", info.Mode().Perm())
	}
	data, err := os.ReadFile(fetched.Path())
	if err != nil || string(data) != "verified region archive" {
		t.Fatalf("fetched data = %q, error = %v", data, err)
	}
	if runner.calls < 5 {
		t.Fatalf("expected upload, remote verification, move and fetch calls; got %d", runner.calls)
	}
}

func TestFetchRejectsForgedRemotePathBeforeCallingRunner(t *testing.T) {
	store, runner := testStore(t)
	ref := Reference{Key: testKey(), BundleSHA256: strings.Repeat("a", 64), ArchiveSHA256: strings.Repeat("b", 64), ArchiveBytes: 1, RemotePath: "gdrive:other-user/file"}
	if _, err := store.Fetch(context.Background(), ref, t.TempDir()); err == nil {
		t.Fatal("Fetch accepted a path outside the configured prefix")
	}
	if runner.calls != 0 {
		t.Fatalf("invalid reference made %d remote calls", runner.calls)
	}
}

func TestMeasureUsageSeparatesPrefixFromOtherDriveUsage(t *testing.T) {
	store, runner := testStore(t)
	archive := testArchive(t)
	if _, err := store.Put(context.Background(), testKey(), archive); err != nil {
		t.Fatal(err)
	}
	runner.otherUsage = 900
	usage, err := store.MeasureUsage(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if usage.PrefixBytes != archive.CompressedSize || usage.AccountBytes != archive.CompressedSize+900 || usage.OtherBytes != 900 || usage.AccountQuotaBytes != 3_000_000_000_000 {
		t.Fatalf("usage = %+v", usage)
	}
}

func TestPutRejectsDuplicateDriveObjectNames(t *testing.T) {
	store, runner := testStore(t)
	archive := testArchive(t)
	finalPath := store.objectPath(testKey(), archive.CompressedHash)
	finalName := path.Base(finalPath)
	runner.objects[finalPath] = []byte("existing object")
	runner.extraNames = []string{finalName}
	if _, err := store.Put(context.Background(), testKey(), archive); err == nil {
		t.Fatal("Put accepted a duplicate Drive object name")
	}
	if runner.calls != 2 {
		t.Fatalf("duplicate object check made %d remote calls, want only mkdir and list", runner.calls)
	}
}

func TestMeasureUsageRequiresFullAccountQuota(t *testing.T) {
	store, runner := testStore(t)
	archive := testArchive(t)
	if _, err := store.Put(context.Background(), testKey(), archive); err != nil {
		t.Fatal(err)
	}
	runner.otherUsage = 4_000_000_000_000
	if _, err := store.MeasureUsage(context.Background()); err == nil {
		t.Fatal("MeasureUsage accepted account usage beyond the reported quota")
	}
}

func TestMeasureUsageRejectsObjectsWithoutKnownSize(t *testing.T) {
	store, runner := testStore(t)
	runner.sizeless = 1
	if _, err := store.MeasureUsage(context.Background()); err == nil {
		t.Fatal("MeasureUsage accepted an incomplete prefix size")
	}
}

func TestEnabledConfigRequiresPrivateRcloneConfigAndSafePrefix(t *testing.T) {
	runner := &fakeRunner{objects: map[string][]byte{}}
	config, cleanup := testConfig(t)
	defer cleanup()
	if _, err := NewWithRunner(Config{Enabled: true, RclonePath: config.RclonePath, ConfigPath: config.ConfigPath, Prefix: "gdrive:../../escape"}, runner); err == nil {
		t.Fatal("accepted remote path traversal")
	}
	if err := os.Chmod(config.ConfigPath, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := NewWithRunner(config, runner); err == nil {
		t.Fatal("accepted group/world-readable rclone config")
	}
}

func TestEnabledConfigRejectsSymlinkedCredentialFile(t *testing.T) {
	runner := &fakeRunner{objects: map[string][]byte{}}
	config, cleanup := testConfig(t)
	defer cleanup()
	link := filepath.Join(t.TempDir(), "rclone.conf")
	if err := os.Symlink(config.ConfigPath, link); err != nil {
		t.Fatal(err)
	}
	config.ConfigPath = link
	if _, err := NewWithRunner(config, runner); err == nil {
		t.Fatal("accepted a symlinked rclone credential file")
	}
}

func TestEnabledConfigRejectsWritableCredentialDirectory(t *testing.T) {
	runner := &fakeRunner{objects: map[string][]byte{}}
	config, cleanup := testConfig(t)
	defer cleanup()
	if err := os.Chmod(filepath.Dir(config.ConfigPath), 0777); err != nil {
		t.Fatal(err)
	}
	if _, err := NewWithRunner(config, runner); err == nil {
		t.Fatal("accepted an rclone config in a directory writable by other users")
	}
}

func TestFetchRequiresPrivateStagingDirectory(t *testing.T) {
	store, _ := testStore(t)
	archive := testArchive(t)
	ref, err := store.Put(context.Background(), testKey(), archive)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0755); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Fetch(context.Background(), ref, dir); err == nil {
		t.Fatal("Fetch accepted a staging directory accessible to other users")
	}
}

func TestLoadConfigReadsDisabledSampleShape(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, "config.local.json")
	data := `{"tier2":{"hard_limit_bytes":200000000000},"tier3":{"enabled":false,"runtime_ready":false,"hard_limit_bytes":3000000000000,"tps_limit":3,"transfers":2,"remote_prefix":"gdrive:fiesta-tier3","rclone_binary":"/usr/bin/rclone","rclone_config":"/etc/fiesta-tiered/rclone.conf"}}`
	if err := os.WriteFile(file, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	config, err := LoadConfig(file)
	if err != nil {
		t.Fatal(err)
	}
	if config.Enabled || config.RuntimeReady || config.HardLimitBytes != 3_000_000_000_000 || config.Prefix != "gdrive:fiesta-tier3" {
		t.Fatalf("loaded config = %+v", config)
	}
}

func testStore(t *testing.T) (*Store, *fakeRunner) {
	t.Helper()
	config, cleanup := testConfig(t)
	t.Cleanup(cleanup)
	runner := &fakeRunner{objects: map[string][]byte{}}
	store, err := NewWithRunner(config, runner)
	if err != nil {
		t.Fatal(err)
	}
	return store, runner
}

func testConfig(t *testing.T) (Config, func()) {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	configPath := filepath.Join(dir, "rclone.conf")
	if err := os.WriteFile(configPath, []byte("[test]\ntype = drive\n"), 0600); err != nil {
		t.Fatal(err)
	}
	return Config{Enabled: true, RuntimeReady: true, HardLimitBytes: 3_000_000_000_000, TPSLimit: 3, Transfers: 2, RclonePath: os.Args[0], ConfigPath: configPath, Prefix: "gdrive:fiesta-tier3"}, func() {}
}

func testArchive(t *testing.T) tier3archive.Archive {
	t.Helper()
	content := []byte("verified region archive")
	file := filepath.Join(t.TempDir(), "region.tar.zst")
	if err := os.WriteFile(file, content, 0600); err != nil {
		t.Fatal(err)
	}
	hash := sha256.Sum256(content)
	return tier3archive.Archive{Path: file, Manifest: objectstore.Manifest{Dimension: "overworld", RegionX: -2, RegionZ: 4, BundleSHA256: strings.Repeat("a", 64)}, CompressedSize: int64(len(content)), CompressedHash: hex.EncodeToString(hash[:])}
}

func testKey() index.Key {
	return index.Key{Dimension: "overworld", RegionX: -2, RegionZ: 4}
}
