package recall

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
)

type Index interface {
	Get(index.Key) (index.Region, error)
	Manifest(index.Key) ([]index.BundleFile, error)
	BeginRecall(index.Key, time.Time) error
	CommitRecall(index.Key, int64, string, time.Time) error
	InFlightMoves() ([]index.Region, error)
}

type Fetcher interface {
	Fetch(context.Context, index.Key, string, string) (objectstore.Prepared, error)
}

type Tier3Fetcher interface {
	Fetch(context.Context, index.Key, index.Region, string) (objectstore.Prepared, error)
}

type Guard interface {
	Acquire(context.Context, index.Key, []string) (Permit, error)
}

type Permit interface {
	Close() error
}

type Manager struct {
	Index       Index
	Tier2       Fetcher
	Tier3       Tier3Fetcher
	Guard       Guard
	Roots       map[string]string
	StagingRoot string
	Now         func() time.Time

	gate chan struct{}
}

type Result struct {
	State      index.State
	RawBytes   int64
	BundleHash string
	Recovered  bool
}

func New(store Index, tier2 Fetcher, guard Guard, roots map[string]string, stagingRoot string) (*Manager, error) {
	if store == nil || tier2 == nil || guard == nil || !filepath.IsAbs(stagingRoot) || len(roots) != 3 {
		return nil, errors.New("index, Tier 2 fetcher, recall guard, three dimension roots, and absolute staging root are required")
	}
	for _, dimension := range []string{"overworld", "nether", "end"} {
		if !filepath.IsAbs(roots[dimension]) {
			return nil, fmt.Errorf("absolute root for %s is required", dimension)
		}
	}
	return &Manager{Index: store, Tier2: tier2, Guard: guard, Roots: roots, StagingRoot: stagingRoot, Now: time.Now, gate: make(chan struct{}, 1)}, nil
}

// Restore keeps the durable remote marker in place until all members have been
// installed and rescanned. An interrupted install can be retried: matching
// local members are accepted, while changed or unexpected files stop recovery.
func (m *Manager) Restore(ctx context.Context, key index.Key) (result Result, retErr error) {
	if m == nil || m.Index == nil || m.Tier2 == nil || m.Guard == nil || m.gate == nil || m.Now == nil {
		return Result{}, errors.New("recall manager is not configured")
	}
	if err := validateKey(key); err != nil {
		return Result{}, err
	}
	select {
	case m.gate <- struct{}{}:
		defer func() { <-m.gate }()
	case <-ctx.Done():
		return Result{}, ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	root := m.Roots[key.Dimension]
	if !filepath.IsAbs(root) {
		return Result{}, errors.New("dimension root is not configured")
	}
	if err := requireRealDir(root); err != nil {
		return Result{}, fmt.Errorf("inspect dimension root: %w", err)
	}
	if err := requireRealDir(m.StagingRoot); err != nil {
		return Result{}, fmt.Errorf("inspect recall staging root: %w", err)
	}
	if err := sameFilesystem(root, m.StagingRoot); err != nil {
		return Result{}, err
	}

	region, err := m.Index.Get(key)
	if err != nil {
		return Result{}, err
	}
	if region.Tier == index.India && region.State == index.Active && !region.RemoteReady && !region.PendingReady {
		files, err := m.Index.Manifest(key)
		if err != nil {
			return Result{}, err
		}
		if err := verifyLocalBundle(ctx, root, key, region, files); err != nil {
			return Result{}, err
		}
		return Result{State: index.Active, RawBytes: region.RawBytes, BundleHash: region.SHA256}, nil
	}
	if region.Pinned || region.PendingReady || region.PendingBytes != 0 || region.PendingStoredSHA256 != "" || !region.RemoteReady || !validHash(region.SHA256) {
		return Result{}, errors.New("only verified remote bundles without pending moves can be recalled")
	}
	switch region.Tier {
	case index.USA:
		if region.State != index.Warm && region.State != index.RecallingT1 || !validHash(region.StoredSHA256) || !strings.EqualFold(region.SHA256, region.StoredSHA256) {
			return Result{}, errors.New("Tier 2 region is not in a verified recallable state")
		}
	case index.Drive:
		if m.Tier3 == nil || region.State != index.Cold && region.State != index.RecallingT1 || !validHash(region.StoredSHA256) || region.StoredBytes <= 0 {
			return Result{}, errors.New("Tier 3 recall requires an enabled archive fetcher and verified cold archive")
		}
	default:
		return Result{}, errors.New("only Tier 2 and Tier 3 regions can be recalled by this manager")
	}
	recovered := region.State == index.RecallingT1
	if region.State == index.Warm || region.State == index.Cold {
		if err := m.Index.BeginRecall(key, m.Now()); err != nil {
			return Result{}, err
		}
	} else if region.State != index.RecallingT1 {
		return Result{}, fmt.Errorf("region state %s is not recallable", region.State)
	}

	files, err := m.Index.Manifest(key)
	if err != nil {
		return Result{}, fmt.Errorf("read trusted bundle manifest: %w", err)
	}
	if err := validateIndexManifest(key, region, files); err != nil {
		return Result{}, err
	}
	var prepared objectstore.Prepared
	switch region.Tier {
	case index.USA:
		prepared, err = m.Tier2.Fetch(ctx, key, m.StagingRoot, region.StoredSHA256)
	case index.Drive:
		prepared, err = m.Tier3.Fetch(ctx, key, region, m.StagingRoot)
	}
	if err != nil {
		return Result{}, fmt.Errorf("fetch Tier %d region: %w", region.Tier, err)
	}
	if err := validatePreparedPath(m.StagingRoot, prepared.Path); err != nil {
		return Result{}, fmt.Errorf("inspect prepared recall path: %w", err)
	}
	defer func() { retErr = errors.Join(retErr, prepared.Cleanup()) }()
	if err := sameFilesystem(root, prepared.Path); err != nil {
		return Result{}, err
	}
	if err := validatePrepared(ctx, prepared, key, region, files); err != nil {
		return Result{}, err
	}
	paths, err := targetPaths(root, key, files)
	if err != nil {
		return Result{}, err
	}
	permit, err := m.Guard.Acquire(ctx, key, paths)
	if err != nil {
		return Result{}, fmt.Errorf("acquire Paper and Chunky recall barrier: %w", err)
	}
	if permit == nil {
		return Result{}, errors.New("recall guard returned no permit")
	}
	defer func() { retErr = errors.Join(retErr, permit.Close()) }()
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	if err := installPrepared(ctx, prepared.Path, root, key, files); err != nil {
		return Result{}, fmt.Errorf("install Tier %d region: %w", region.Tier, err)
	}
	if err := verifyLocalBundle(ctx, root, key, region, files); err != nil {
		return Result{}, fmt.Errorf("verify installed region: %w", err)
	}
	if err := m.Index.CommitRecall(key, region.RawBytes, region.SHA256, m.Now()); err != nil {
		return Result{}, fmt.Errorf("commit recalled region; remote marker remains authoritative: %w", err)
	}
	return Result{State: index.Active, RawBytes: region.RawBytes, BundleHash: region.SHA256, Recovered: recovered}, nil
}

// Reconcile finishes interrupted Tier 2 recalls before a world is mounted.
// Unsupported in-flight states remain a hard startup error.
func (m *Manager) Reconcile(ctx context.Context) error {
	if m == nil || m.Index == nil {
		return errors.New("recall manager is not configured")
	}
	pending, err := m.Index.InFlightMoves()
	if err != nil {
		return fmt.Errorf("list interrupted recalls: %w", err)
	}
	for _, region := range pending {
		if err := ctx.Err(); err != nil {
			return err
		}
		if region.State != index.RecallingT1 {
			return fmt.Errorf("cannot reconcile unsupported in-flight state %s for %s/%d/%d", region.State, region.Dimension, region.RegionX, region.RegionZ)
		}
		if region.Tier != index.USA && region.Tier != index.Drive {
			return fmt.Errorf("cannot recover unsupported recall tier %d for %s/%d/%d", region.Tier, region.Dimension, region.RegionX, region.RegionZ)
		}
		if region.Tier == index.Drive && m.Tier3 == nil {
			return fmt.Errorf("cannot recover Tier 3 recall without an enabled archive fetcher for %s/%d/%d", region.Dimension, region.RegionX, region.RegionZ)
		}
		if _, err := m.Restore(ctx, region.Key); err != nil {
			return fmt.Errorf("recover %s region %d,%d before mount: %w", region.Dimension, region.RegionX, region.RegionZ, err)
		}
	}
	return nil
}

func (m *Manager) RestoreForStartup(ctx context.Context, key index.Key) error {
	result, err := m.Restore(ctx, key)
	if err != nil {
		return err
	}
	if result.State != index.Active {
		return errors.New("startup recall did not reach active Tier 1 state")
	}
	return nil
}

func validateIndexManifest(key index.Key, region index.Region, files []index.BundleFile) error {
	if len(files) == 0 || index.BundleManifestHash(files) != strings.ToLower(region.SHA256) {
		return errors.New("trusted index manifest does not match the region hash")
	}
	var total int64
	terrain := false
	for _, file := range files {
		if !validMember(key, file) || total > int64(^uint64(0)>>1)-file.RawBytes {
			return errors.New("trusted index manifest contains an invalid member")
		}
		total += file.RawBytes
		if file.Component == "region" && file.Filename == fmt.Sprintf("r.%d.%d.mca", key.RegionX, key.RegionZ) {
			terrain = true
		}
	}
	if !terrain || total != region.RawBytes {
		return errors.New("trusted index manifest size or terrain member is inconsistent")
	}
	return nil
}

func validatePrepared(ctx context.Context, prepared objectstore.Prepared, key index.Key, region index.Region, expected []index.BundleFile) error {
	if prepared.Manifest.Version != 1 || prepared.Manifest.RawBytes != region.RawBytes || prepared.Manifest.Dimension != key.Dimension || prepared.Manifest.RegionX != key.RegionX || prepared.Manifest.RegionZ != key.RegionZ || prepared.Manifest.BundleSHA256 != strings.ToLower(region.SHA256) {
		return errors.New("fetched bundle identity or hash differs from the trusted index")
	}
	preparedFiles := make([]index.BundleFile, 0, len(prepared.Manifest.Files))
	for _, file := range prepared.Manifest.Files {
		preparedFiles = append(preparedFiles, index.BundleFile{Component: file.Component, Filename: file.Filename, RawBytes: file.RawBytes, SHA256: file.SHA256, Mode: file.Mode, ModTime: file.ModTime})
	}
	if index.BundleManifestHash(preparedFiles) != index.BundleManifestHash(expected) {
		return errors.New("fetched manifest differs from the trusted index manifest")
	}
	actual, err := bundle.ScanRegion(ctx, prepared.Path, key)
	if err != nil {
		return fmt.Errorf("scan fetched bundle: %w", err)
	}
	if index.BundleManifestHash(actual) != index.BundleManifestHash(expected) {
		return errors.New("fetched files differ from the trusted index manifest")
	}
	return nil
}

func installPrepared(ctx context.Context, preparedRoot, dimensionRoot string, key index.Key, files []index.BundleFile) error {
	rootFD, err := openDir(dimensionRoot)
	if err != nil {
		return err
	}
	defer unix.Close(rootFD)
	stageFD, err := openDir(preparedRoot)
	if err != nil {
		return err
	}
	defer unix.Close(stageFD)

	expected := make(map[string]map[string]struct{})
	components := make(map[string]struct{})
	for _, file := range files {
		if !validMember(key, file) {
			return errors.New("refusing unsafe region member path")
		}
		components[file.Component] = struct{}{}
		if expected[file.Component] == nil {
			expected[file.Component] = make(map[string]struct{})
		}
		expected[file.Component][file.Filename] = struct{}{}
	}
	ordered := make([]string, 0, len(components))
	for component := range components {
		ordered = append(ordered, component)
	}
	sort.Strings(ordered)
	for _, component := range ordered {
		if err := ctx.Err(); err != nil {
			return err
		}
		destFD, err := openOrCreateDir(rootFD, component)
		if err != nil {
			return fmt.Errorf("open destination %s directory: %w", component, err)
		}
		srcFD, err := openChildDir(stageFD, component)
		if err != nil {
			_ = unix.Close(destFD)
			return fmt.Errorf("open staged %s directory: %w", component, err)
		}
		if err := rejectUnexpectedMembers(destFD, key, expected[component]); err != nil {
			_ = unix.Close(srcFD)
			_ = unix.Close(destFD)
			return fmt.Errorf("inspect destination %s directory: %w", component, err)
		}
		for _, file := range files {
			if file.Component != component {
				continue
			}
			if err := installMember(ctx, srcFD, destFD, file); err != nil {
				_ = unix.Close(srcFD)
				_ = unix.Close(destFD)
				return fmt.Errorf("install %s/%s: %w", component, file.Filename, err)
			}
		}
		if err := unix.Fsync(destFD); err != nil {
			_ = unix.Close(srcFD)
			_ = unix.Close(destFD)
			return err
		}
		_ = unix.Close(srcFD)
		_ = unix.Close(destFD)
	}
	return unix.Fsync(rootFD)
}

func installMember(ctx context.Context, srcFD, destFD int, expected index.BundleFile) error {
	if err := verifyMemberAt(ctx, srcFD, expected); err != nil {
		return fmt.Errorf("staged member is invalid: %w", err)
	}
	err := unix.Renameat2(srcFD, expected.Filename, destFD, expected.Filename, unix.RENAME_NOREPLACE)
	if err != nil && !errors.Is(err, unix.EEXIST) {
		return err
	}
	if err := verifyMemberAt(ctx, destFD, expected); err != nil {
		return fmt.Errorf("installed member is invalid: %w", err)
	}
	if err := unix.Fsync(destFD); err != nil {
		return err
	}
	return unix.Fsync(srcFD)
}

func verifyLocalBundle(ctx context.Context, root string, key index.Key, region index.Region, expected []index.BundleFile) error {
	if err := validateIndexManifest(key, region, expected); err != nil {
		return err
	}
	actual, err := bundle.ScanRegion(ctx, root, key)
	if err != nil {
		return err
	}
	if index.BundleManifestHash(actual) != strings.ToLower(region.SHA256) || index.BundleManifestHash(expected) != strings.ToLower(region.SHA256) {
		return errors.New("local region bundle does not match the trusted index")
	}
	return nil
}

func rejectUnexpectedMembers(dirFD int, key index.Key, expected map[string]struct{}) error {
	dup, err := unix.Dup(dirFD)
	if err != nil {
		return err
	}
	directory := os.NewFile(uintptr(dup), "region-directory")
	entries, readErr := directory.ReadDir(-1)
	closeErr := directory.Close()
	if readErr != nil || closeErr != nil {
		return errors.Join(readErr, closeErr)
	}
	for _, entry := range entries {
		belongs, err := bundle.IsRegionMember(entry.Name(), key)
		if err != nil {
			return err
		}
		if belongs {
			if _, ok := expected[entry.Name()]; !ok {
				return fmt.Errorf("unexpected local member %s", entry.Name())
			}
		}
	}
	return nil
}

func verifyMemberAt(ctx context.Context, dirFD int, expected index.BundleFile) error {
	fd, err := unix.Openat(dirFD, expected.Filename, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	file := os.NewFile(uintptr(fd), expected.Filename)
	if file == nil {
		_ = unix.Close(fd)
		return errors.New("could not open region member descriptor")
	}
	defer file.Close()
	var before unix.Stat_t
	if err := unix.Fstat(fd, &before); err != nil {
		return err
	}
	if before.Mode&unix.S_IFMT != unix.S_IFREG || before.Size != expected.RawBytes || before.Mode&0777 != expected.Mode&0777 || !time.Unix(before.Mtim.Sec, before.Mtim.Nsec).Equal(expected.ModTime) {
		return errors.New("member metadata differs from its manifest")
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	hash := sha256.New()
	if err := copyContext(ctx, hash, file); err != nil {
		return err
	}
	var after unix.Stat_t
	if err := unix.Fstat(fd, &after); err != nil {
		return err
	}
	if !sameStat(before, after) || hex.EncodeToString(hash.Sum(nil)) != strings.ToLower(expected.SHA256) {
		return errors.New("member changed during hash verification")
	}
	return nil
}

func copyContext(ctx context.Context, dst io.Writer, src io.Reader) error {
	buffer := make([]byte, 1<<20)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		count, err := src.Read(buffer)
		if count > 0 {
			written, writeErr := dst.Write(buffer[:count])
			if writeErr != nil {
				return writeErr
			}
			if written != count {
				return io.ErrShortWrite
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func sameStat(left, right unix.Stat_t) bool {
	return left.Dev == right.Dev && left.Ino == right.Ino && left.Mode == right.Mode && left.Size == right.Size && left.Mtim == right.Mtim && left.Ctim == right.Ctim
}

func targetPaths(root string, key index.Key, files []index.BundleFile) ([]string, error) {
	paths := make([]string, 0, len(files))
	for _, file := range files {
		if !validMember(key, file) {
			return nil, errors.New("index manifest contains an unsafe path")
		}
		paths = append(paths, filepath.Join(root, file.Component, file.Filename))
	}
	sort.Strings(paths)
	return paths, nil
}

func openDir(path string) (int, error) {
	if err := requireRealDir(path); err != nil {
		return -1, err
	}
	return unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
}

func openChildDir(parentFD int, name string) (int, error) {
	return unix.Openat(parentFD, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
}

func openOrCreateDir(parentFD int, name string) (int, error) {
	err := unix.Mkdirat(parentFD, name, 0755)
	if err != nil && !errors.Is(err, unix.EEXIST) {
		return -1, err
	}
	fd, err := openChildDir(parentFD, name)
	if err != nil {
		return -1, err
	}
	if err := unix.Fsync(parentFD); err != nil {
		_ = unix.Close(fd)
		return -1, err
	}
	return fd, nil
}

func requireRealDir(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return errors.New("path must be a real directory")
	}
	return nil
}

func validatePreparedPath(stagingRoot, preparedPath string) error {
	if !filepath.IsAbs(preparedPath) || filepath.Dir(filepath.Clean(preparedPath)) != filepath.Clean(stagingRoot) || filepath.Clean(preparedPath) == filepath.Clean(stagingRoot) {
		return errors.New("prepared bundle must be a direct child of the configured staging root")
	}
	return requireRealDir(preparedPath)
}

func sameFilesystem(left, right string) error {
	var leftStat, rightStat unix.Stat_t
	if err := unix.Stat(left, &leftStat); err != nil {
		return err
	}
	if err := unix.Stat(right, &rightStat); err != nil {
		return err
	}
	if leftStat.Dev != rightStat.Dev {
		return errors.New("Tier 2 recall staging and world root must share a filesystem for no-replace atomic installation")
	}
	return nil
}

func validMember(key index.Key, file index.BundleFile) bool {
	if file.Component != "region" && file.Component != "entities" && file.Component != "poi" || file.RawBytes <= 0 || file.Mode&^0777 != 0 || !validHash(file.SHA256) || filepath.Base(file.Filename) != file.Filename || strings.ContainsAny(file.Filename, "/\\\x00") {
		return false
	}
	if strings.HasSuffix(file.Filename, ".mca") && file.RawBytes < 8192 {
		return false
	}
	belongs, err := bundle.IsRegionMember(file.Filename, key)
	return err == nil && belongs
}

func validateKey(key index.Key) error {
	if key.Dimension != "overworld" && key.Dimension != "nether" && key.Dimension != "end" {
		return errors.New("invalid region dimension")
	}
	return nil
}

func validHash(value string) bool {
	if len(value) != sha256.Size*2 {
		return false
	}
	for _, char := range value {
		if !('0' <= char && char <= '9') && !('a' <= char && char <= 'f') && !('A' <= char && char <= 'F') {
			return false
		}
	}
	return true
}
