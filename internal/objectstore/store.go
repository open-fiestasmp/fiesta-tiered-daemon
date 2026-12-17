package objectstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/localspace"
)

// ErrObjectAbsent means the object directory itself is absent. A missing
// member or manifest in an existing object is corruption, not absence.
var ErrObjectAbsent = errors.New("region object directory is absent")

type File struct {
	Component string    `json:"component"`
	Filename  string    `json:"filename"`
	RawBytes  int64     `json:"raw_bytes"`
	SHA256    string    `json:"sha256"`
	Mode      uint32    `json:"mode"`
	ModTime   time.Time `json:"mod_time"`
}

type Manifest struct {
	Version      int    `json:"version"`
	Dimension    string `json:"dimension"`
	RegionX      int64  `json:"region_x"`
	RegionZ      int64  `json:"region_z"`
	RawBytes     int64  `json:"raw_bytes"`
	BundleSHA256 string `json:"bundle_sha256"`
	Files        []File `json:"files"`
}

// UploadStage identifies an unpublished transfer without trusting its contents.
type UploadStage struct {
	Name         string
	Key          index.Key
	BundleSHA256 string
	Empty        bool
}

type Prepared struct {
	Path     string
	Manifest Manifest
	stage    *localspace.Stage
}

func NewPrepared(stage *localspace.Stage, manifest Manifest) Prepared {
	return Prepared{Path: stage.Path(), Manifest: manifest, stage: stage}
}

func (p Prepared) Cleanup() error {
	if p.stage == nil {
		return errors.New("prepared recall has no staging reservation")
	}
	if err := p.stage.Cleanup(); err != nil {
		return errors.Join(err, p.stage.Abandon())
	}
	return nil
}

type Store struct {
	root string
}

// CheckStaging refuses to ignore files left by an interrupted publication.
// Call it while all store writers are stopped.
func (s *Store) CheckStaging(ctx context.Context) error {
	if s == nil || s.root == "" {
		return errors.New("object store is not initialized")
	}
	root, err := filepath.EvalSymlinks(s.root)
	if err != nil || root != s.root {
		return errors.New("object store root is unavailable or unsafe")
	}
	objects, err := os.Lstat(filepath.Join(root, "objects"))
	if err != nil || !objects.IsDir() || objects.Mode()&os.ModeSymlink != 0 {
		return errors.New("object store directory is unavailable or unsafe")
	}
	for _, dimension := range []string{"overworld", "nether", "end"} {
		if err := ctx.Err(); err != nil {
			return err
		}
		dir := filepath.Join(root, "objects", dimension)
		info, err := os.Lstat(dir)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return errors.New("object store staging directory is unavailable or unsafe")
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), ".region-stage-") {
				return errors.New("interrupted object stage requires review")
			}
		}
	}
	return nil
}

type objectLockID struct {
	root string
	key  index.Key
}

type objectLock struct {
	gate chan struct{}
	refs int
}

var objectLocks struct {
	sync.Mutex
	locks map[objectLockID]*objectLock
}

func New(root string) (*Store, error) {
	if !filepath.IsAbs(root) {
		return nil, errors.New("object store root must be absolute")
	}
	if err := ensureDirectory(root); err != nil {
		return nil, err
	}
	root, err := filepath.EvalSymlinks(root)
	if err != nil {
		return nil, err
	}
	objects := filepath.Join(root, "objects")
	if err := ensureDirectory(objects); err != nil {
		return nil, err
	}
	return &Store{root: root}, nil
}

// Put copies and verifies one complete terrain/entities/POI region bundle.
// It publishes the object with a same-filesystem directory rename; it does not
// update a remote marker or remove the source region.
func (s *Store) Put(ctx context.Context, dimensionRoot string, key index.Key) (Manifest, error) {
	if err := validateKey(key); err != nil {
		return Manifest{}, err
	}
	unlock, err := s.lock(ctx, key)
	if err != nil {
		return Manifest{}, err
	}
	defer unlock()
	files, err := bundle.ScanRegion(ctx, dimensionRoot, key)
	if err != nil {
		return Manifest{}, err
	}
	manifest, err := newManifest(key, files)
	if err != nil {
		return Manifest{}, err
	}
	if _, err := s.checkedObjectPath(key); err != nil && !errors.Is(err, ErrObjectAbsent) {
		return Manifest{}, err
	}
	parent := filepath.Join(s.root, "objects", key.Dimension)
	if err := ensureDirectory(parent); err != nil {
		return Manifest{}, err
	}
	final := objectPath(s.root, key)
	if info, err := os.Lstat(final); err == nil {
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return Manifest{}, errors.New("existing object path is not a real directory")
		}
		existing, err := verifyObject(ctx, final, key)
		if err != nil {
			return Manifest{}, err
		}
		if existing.BundleSHA256 != manifest.BundleSHA256 {
			return Manifest{}, errors.New("a different object already exists for this region")
		}
		return existing, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return Manifest{}, err
	}
	stage, err := os.MkdirTemp(parent, ".region-stage-")
	if err != nil {
		return Manifest{}, err
	}
	committed := false
	defer func() {
		if !committed {
			_ = os.RemoveAll(stage)
		}
	}()
	for _, file := range manifest.Files {
		if err := ctx.Err(); err != nil {
			return Manifest{}, err
		}
		componentDir := filepath.Join(stage, file.Component)
		if err := ensureDirectory(componentDir); err != nil {
			return Manifest{}, err
		}
		sourceDir := filepath.Join(dimensionRoot, file.Component)
		if err := copyStable(ctx, sourceDir, componentDir, file); err != nil {
			return Manifest{}, fmt.Errorf("copy %s/%s: %w", file.Component, file.Filename, err)
		}
	}
	if err := writeManifest(stage, manifest); err != nil {
		return Manifest{}, err
	}
	if err := syncDirectory(stage); err != nil {
		return Manifest{}, err
	}
	if err := os.Rename(stage, final); err != nil {
		if info, statErr := os.Lstat(final); statErr == nil && info.IsDir() && info.Mode()&os.ModeSymlink == 0 {
			existing, verifyErr := verifyObject(ctx, final, key)
			if verifyErr == nil && existing.BundleSHA256 == manifest.BundleSHA256 {
				return existing, nil
			}
		}
		return Manifest{}, err
	}
	committed = true
	if err := syncDirectory(parent); err != nil {
		return Manifest{}, err
	}
	return manifest, nil
}

func (s *Store) Verify(ctx context.Context, key index.Key, expectedBundleSHA256 string) (Manifest, error) {
	if err := validateKey(key); err != nil {
		return Manifest{}, err
	}
	unlock, err := s.lock(ctx, key)
	if err != nil {
		return Manifest{}, err
	}
	defer unlock()
	if !validHash(expectedBundleSHA256) {
		return Manifest{}, errors.New("trusted bundle SHA-256 is required")
	}
	path, err := s.checkedObjectPath(key)
	if err != nil {
		return Manifest{}, err
	}
	manifest, err := verifyObject(ctx, path, key)
	if err != nil {
		return Manifest{}, err
	}
	if manifest.BundleSHA256 != strings.ToLower(expectedBundleSHA256) {
		return Manifest{}, errors.New("bundle SHA-256 does not match the trusted index")
	}
	return manifest, nil
}

// RemoveVerified deletes an unreferenced object only after verifying its
// complete manifest and all member hashes. The caller must prove that no
// durable index marker or in-flight restore references this object.
func (s *Store) RemoveVerified(ctx context.Context, key index.Key, expectedBundleSHA256 string) error {
	if err := validateKey(key); err != nil {
		return err
	}
	unlock, err := s.lock(ctx, key)
	if err != nil {
		return err
	}
	defer unlock()
	if !validHash(expectedBundleSHA256) {
		return errors.New("trusted bundle SHA-256 is required")
	}
	path, err := s.checkedObjectPath(key)
	if err != nil {
		return err
	}
	manifest, err := verifyObject(ctx, path, key)
	if err != nil {
		return err
	}
	if manifest.BundleSHA256 != strings.ToLower(expectedBundleSHA256) {
		return errors.New("bundle SHA-256 does not match the trusted index")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	object := objectPath(s.root, key)
	parent := filepath.Dir(object)
	if err := os.RemoveAll(object); err != nil {
		return err
	}
	return syncDirectory(parent)
}

func (s *Store) checkedObjectPath(key index.Key) (string, error) {
	resolved, err := filepath.EvalSymlinks(s.root)
	if err != nil || resolved != s.root {
		return "", errors.New("region object store root is unavailable or unsafe")
	}
	info, err := os.Lstat(s.root)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return "", errors.New("region object store root is not a real directory")
	}
	for _, parent := range []string{filepath.Join(s.root, "objects"), filepath.Join(s.root, "objects", key.Dimension)} {
		info, err := os.Lstat(parent)
		if errors.Is(err, os.ErrNotExist) && filepath.Base(parent) == key.Dimension {
			break
		}
		if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return "", errors.New("region object store parent is unavailable or unsafe")
		}
	}
	path := objectPath(s.root, key)
	if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) {
		return "", errors.Join(ErrObjectAbsent, err)
	} else if err != nil {
		return "", err
	}
	return path, nil
}

// Fetch verifies every stored member and returns a complete temporary bundle.
// The caller must keep it staged until it can install the whole bundle safely.
func (s *Store) Fetch(ctx context.Context, key index.Key, stagingRoot, expectedBundleSHA256 string, ledger *localspace.Ledger) (result Prepared, err error) {
	if err := validateKey(key); err != nil {
		return Prepared{}, err
	}
	if !validHash(expectedBundleSHA256) {
		return Prepared{}, errors.New("trusted bundle SHA-256 is required")
	}
	if !filepath.IsAbs(stagingRoot) {
		return Prepared{}, errors.New("restore staging root must be absolute")
	}
	unlock, err := s.lock(ctx, key)
	if err != nil {
		return Prepared{}, err
	}
	defer unlock()
	object, err := s.checkedObjectPath(key)
	if err != nil {
		return Prepared{}, err
	}
	manifest, err := verifyObject(ctx, object, key)
	if err != nil {
		return Prepared{}, err
	}
	if manifest.BundleSHA256 != strings.ToLower(expectedBundleSHA256) {
		return Prepared{}, errors.New("bundle SHA-256 does not match the trusted index")
	}
	size, err := localspace.StageSize(manifest.RawBytes, len(manifest.Files))
	if err != nil {
		return Prepared{}, err
	}
	stage, err := ledger.NewStage(ctx, stagingRoot, size, localspace.Reference{
		Source: "local", Dimension: key.Dimension, RegionX: key.RegionX, RegionZ: key.RegionZ,
		BundleSHA256: manifest.BundleSHA256,
	})
	if err != nil {
		return Prepared{}, err
	}
	prepared := NewPrepared(stage, manifest)
	complete := false
	defer func() {
		if !complete && prepared.Path != "" {
			err = errors.Join(err, prepared.Cleanup())
		}
	}()
	for _, file := range manifest.Files {
		if err := ctx.Err(); err != nil {
			return Prepared{}, err
		}
		componentDir := filepath.Join(prepared.Path, file.Component)
		if err := ensureDirectory(componentDir); err != nil {
			return Prepared{}, err
		}
		if err := copyStable(ctx, filepath.Join(object, file.Component), componentDir, file); err != nil {
			return Prepared{}, fmt.Errorf("fetch %s/%s: %w", file.Component, file.Filename, err)
		}
	}
	if err := writeManifest(prepared.Path, manifest); err != nil {
		return Prepared{}, err
	}
	if err := syncDirectory(prepared.Path); err != nil {
		return Prepared{}, err
	}
	complete = true
	return prepared, nil
}

func (s *Store) lock(ctx context.Context, key index.Key) (func(), error) {
	if s == nil || s.root == "" {
		return nil, errors.New("object store is not initialized")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	id := objectLockID{root: s.root, key: key}
	objectLocks.Lock()
	lock := objectLocks.locks[id]
	if lock == nil {
		lock = &objectLock{gate: make(chan struct{}, 1)}
		if objectLocks.locks == nil {
			objectLocks.locks = make(map[objectLockID]*objectLock)
		}
		objectLocks.locks[id] = lock
	}
	lock.refs++
	objectLocks.Unlock()
	select {
	case lock.gate <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-lock.gate
			objectLocks.Lock()
			lock.refs--
			if lock.refs == 0 {
				delete(objectLocks.locks, id)
			}
			objectLocks.Unlock()
			return nil, err
		}
		return func() {
			<-lock.gate
			objectLocks.Lock()
			lock.refs--
			if lock.refs == 0 {
				delete(objectLocks.locks, id)
			}
			objectLocks.Unlock()
		}, nil
	case <-ctx.Done():
		objectLocks.Lock()
		lock.refs--
		if lock.refs == 0 {
			delete(objectLocks.locks, id)
		}
		objectLocks.Unlock()
		return nil, ctx.Err()
	}
}

func objectPath(root string, key index.Key) string {
	return filepath.Join(root, "objects", key.Dimension, fmt.Sprintf("r.%d.%d", key.RegionX, key.RegionZ))
}

func newManifest(key index.Key, files []index.BundleFile) (Manifest, error) {
	manifest := Manifest{Version: 1, Dimension: key.Dimension, RegionX: key.RegionX, RegionZ: key.RegionZ}
	for _, file := range files {
		manifest.Files = append(manifest.Files, File{
			Component: file.Component,
			Filename:  file.Filename,
			RawBytes:  file.RawBytes,
			SHA256:    strings.ToLower(file.SHA256),
			Mode:      file.Mode & 0777,
			ModTime:   file.ModTime.UTC(),
		})
	}
	sortFiles(manifest.Files)
	if err := validateManifest(manifest, key); err != nil {
		return Manifest{}, err
	}
	for _, file := range manifest.Files {
		if manifest.RawBytes > int64(^uint64(0)>>1)-file.RawBytes {
			return Manifest{}, errors.New("bundle size overflows int64")
		}
		manifest.RawBytes += file.RawBytes
	}
	manifest.BundleSHA256 = bundleHash(manifest.Files)
	return manifest, nil
}

func verifyObject(ctx context.Context, path string, key index.Key) (Manifest, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return Manifest{}, err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return Manifest{}, errors.New("region object is not a real directory")
	}
	manifest, err := readManifest(path)
	if err != nil {
		return Manifest{}, err
	}
	if err := validateManifest(manifest, key); err != nil {
		return Manifest{}, err
	}
	if manifest.RawBytes != rawBytes(manifest.Files) || manifest.BundleSHA256 != bundleHash(manifest.Files) {
		return Manifest{}, errors.New("region manifest aggregate does not match its members")
	}
	if err := checkMembers(path, manifest); err != nil {
		return Manifest{}, err
	}
	for _, file := range manifest.Files {
		if err := ctx.Err(); err != nil {
			return Manifest{}, err
		}
		if err := verifyFile(ctx, filepath.Join(path, file.Component), file); err != nil {
			return Manifest{}, fmt.Errorf("verify %s/%s: %w", file.Component, file.Filename, err)
		}
	}
	return manifest, nil
}

func readManifest(root string) (Manifest, error) {
	path := filepath.Join(root, "manifest.json")
	fd, err := syscall.Open(path, syscall.O_RDONLY|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return Manifest{}, err
	}
	file := os.NewFile(uintptr(fd), path)
	defer file.Close()
	var st syscall.Stat_t
	if err := syscall.Fstat(fd, &st); err != nil {
		return Manifest{}, err
	}
	if st.Mode&syscall.S_IFMT != syscall.S_IFREG || st.Size <= 0 || st.Size > 4<<20 {
		return Manifest{}, errors.New("manifest must be a regular file no larger than 4 MiB")
	}
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	var manifest Manifest
	if err := decoder.Decode(&manifest); err != nil {
		return Manifest{}, err
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return Manifest{}, errors.New("manifest has trailing JSON data")
		}
		return Manifest{}, err
	}
	return manifest, nil
}

func validateManifest(manifest Manifest, key index.Key) error {
	if manifest.Version != 1 || manifest.Dimension != key.Dimension || manifest.RegionX != key.RegionX || manifest.RegionZ != key.RegionZ {
		return errors.New("manifest identity does not match the requested region")
	}
	if key.Dimension != "overworld" && key.Dimension != "nether" && key.Dimension != "end" {
		return errors.New("invalid dimension")
	}
	if len(manifest.Files) == 0 || len(manifest.Files) > 4096 {
		return errors.New("manifest must contain between 1 and 4096 members")
	}
	seen := make(map[string]struct{}, len(manifest.Files))
	terrain := false
	for _, file := range manifest.Files {
		if file.Component != "region" && file.Component != "entities" && file.Component != "poi" {
			return errors.New("manifest contains an invalid component")
		}
		if file.Filename == "" || filepath.Base(file.Filename) != file.Filename || strings.ContainsAny(file.Filename, "/\\\x00") {
			return errors.New("manifest contains an unsafe filename")
		}
		if file.RawBytes <= 0 || file.Mode > 0777 || !validHash(file.SHA256) {
			return errors.New("manifest contains invalid file metadata")
		}
		if !belongsToRegion(file.Filename, key) {
			return errors.New("manifest filename does not belong to its region")
		}
		identity := file.Component + "\x00" + file.Filename
		if _, exists := seen[identity]; exists {
			return errors.New("manifest contains a duplicate member")
		}
		seen[identity] = struct{}{}
		if file.Component == "region" && file.Filename == fmt.Sprintf("r.%d.%d.mca", key.RegionX, key.RegionZ) {
			terrain = true
		}
	}
	if !terrain {
		return errors.New("manifest is missing its terrain region file")
	}
	return nil
}

func belongsToRegion(name string, key index.Key) bool {
	if strings.HasPrefix(name, "r.") && strings.HasSuffix(name, ".mca") {
		var x, z int64
		if _, err := fmt.Sscanf(name, "r.%d.%d.mca", &x, &z); err != nil || name != fmt.Sprintf("r.%d.%d.mca", x, z) {
			return false
		}
		return x == key.RegionX && z == key.RegionZ
	}
	if strings.HasPrefix(name, "c.") && strings.HasSuffix(name, ".mcc") {
		var x, z int64
		if _, err := fmt.Sscanf(name, "c.%d.%d.mcc", &x, &z); err != nil || name != fmt.Sprintf("c.%d.%d.mcc", x, z) {
			return false
		}
		return floorDiv(x, 32) == key.RegionX && floorDiv(z, 32) == key.RegionZ
	}
	return false
}

func copyStable(ctx context.Context, sourceDir, destinationDir string, expected File) error {
	if err := realDirectory(sourceDir); err != nil {
		return err
	}
	sourcePath := filepath.Join(sourceDir, expected.Filename)
	sourceFD, err := syscall.Open(sourcePath, syscall.O_RDONLY|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	source := os.NewFile(uintptr(sourceFD), sourcePath)
	defer source.Close()
	var before syscall.Stat_t
	if err := syscall.Fstat(sourceFD, &before); err != nil {
		return err
	}
	if before.Mode&syscall.S_IFMT != syscall.S_IFREG || before.Size != expected.RawBytes {
		return errors.New("source is not the expected regular file")
	}
	destinationPath := filepath.Join(destinationDir, expected.Filename)
	destination, err := os.OpenFile(destinationPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	copyErr := copyAndHash(ctx, destination, source, expected)
	if copyErr == nil {
		copyErr = destination.Sync()
	}
	closeErr := destination.Close()
	if copyErr != nil {
		return copyErr
	}
	if closeErr != nil {
		return closeErr
	}
	var after syscall.Stat_t
	if err := syscall.Fstat(sourceFD, &after); err != nil {
		return err
	}
	if before.Dev != after.Dev || before.Ino != after.Ino || before.Size != after.Size || before.Mtim != after.Mtim || before.Ctim != after.Ctim {
		return errors.New("source changed during copy")
	}
	if err := os.Chtimes(destinationPath, expected.ModTime, expected.ModTime); err != nil {
		return err
	}
	return syncDirectory(destinationDir)
}

func verifyFile(ctx context.Context, dir string, expected File) error {
	if err := realDirectory(dir); err != nil {
		return err
	}
	path := filepath.Join(dir, expected.Filename)
	fd, err := syscall.Open(path, syscall.O_RDONLY|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	file := os.NewFile(uintptr(fd), path)
	defer file.Close()
	var st syscall.Stat_t
	if err := syscall.Fstat(fd, &st); err != nil {
		return err
	}
	if st.Mode&syscall.S_IFMT != syscall.S_IFREG || st.Size != expected.RawBytes {
		return errors.New("stored file size or type does not match the manifest")
	}
	if err := copyAndHash(ctx, io.Discard, file, expected); err != nil {
		return err
	}
	var after syscall.Stat_t
	if err := syscall.Fstat(fd, &after); err != nil {
		return err
	}
	if st.Dev != after.Dev || st.Ino != after.Ino || st.Size != after.Size || st.Mtim != after.Mtim || st.Ctim != after.Ctim {
		return errors.New("stored file changed during verification")
	}
	return nil
}

func copyAndHash(ctx context.Context, destination io.Writer, source io.Reader, expected File) error {
	h := sha256.New()
	writer := io.MultiWriter(destination, h)
	buffer := make([]byte, 1<<20)
	var total int64
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		count, err := source.Read(buffer)
		if count > 0 {
			total += int64(count)
			if total > expected.RawBytes {
				return errors.New("file is larger than its manifest size")
			}
			if _, writeErr := writer.Write(buffer[:count]); writeErr != nil {
				return writeErr
			}
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
	}
	if total != expected.RawBytes || hex.EncodeToString(h.Sum(nil)) != strings.ToLower(expected.SHA256) {
		return errors.New("file size or SHA-256 does not match the manifest")
	}
	return nil
}

func writeManifest(root string, manifest Manifest) error {
	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	path := filepath.Join(root, "manifest.json")
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	if _, err := file.Write(data); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	return file.Close()
}

func ensureDirectory(path string) error {
	if err := os.MkdirAll(path, 0700); err != nil {
		return err
	}
	return realDirectory(path)
}

func realDirectory(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return errors.New("path component must be a real directory")
	}
	return nil
}

func syncDirectory(path string) error {
	directory, err := os.Open(path)
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}

func sortFiles(files []File) {
	sort.Slice(files, func(i, j int) bool {
		if files[i].Component != files[j].Component {
			return files[i].Component < files[j].Component
		}
		return files[i].Filename < files[j].Filename
	})
}

func bundleHash(files []File) string {
	indexed := make([]index.BundleFile, 0, len(files))
	for _, file := range files {
		indexed = append(indexed, index.BundleFile{
			Component: file.Component,
			Filename:  file.Filename,
			RawBytes:  file.RawBytes,
			SHA256:    file.SHA256,
			Mode:      file.Mode,
			ModTime:   file.ModTime,
		})
	}
	return index.BundleManifestHash(indexed)
}

func rawBytes(files []File) int64 {
	var total int64
	for _, file := range files {
		if file.RawBytes < 0 || total > int64(^uint64(0)>>1)-file.RawBytes {
			return -1
		}
		total += file.RawBytes
	}
	return total
}

func validHash(value string) bool {
	if len(value) != 64 {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}

func validateKey(key index.Key) error {
	if key.Dimension != "overworld" && key.Dimension != "nether" && key.Dimension != "end" {
		return errors.New("invalid dimension")
	}
	return nil
}

func checkMembers(root string, manifest Manifest) error {
	expectedComponents := make(map[string]map[string]struct{})
	for _, file := range manifest.Files {
		if expectedComponents[file.Component] == nil {
			expectedComponents[file.Component] = make(map[string]struct{})
		}
		expectedComponents[file.Component][file.Filename] = struct{}{}
	}
	rootEntries, err := os.ReadDir(root)
	if err != nil {
		return err
	}
	if len(rootEntries) != len(expectedComponents)+1 {
		return errors.New("region object has unexpected top-level entries")
	}
	manifestInfo, err := os.Lstat(filepath.Join(root, "manifest.json"))
	if err != nil {
		return err
	}
	if !manifestInfo.Mode().IsRegular() || manifestInfo.Mode()&os.ModeSymlink != 0 {
		return errors.New("manifest path is not a regular file")
	}
	for _, entry := range rootEntries {
		if entry.Name() == "manifest.json" {
			continue
		}
		names, ok := expectedComponents[entry.Name()]
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if !ok || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return errors.New("region object has an unexpected component directory")
		}
		componentEntries, err := os.ReadDir(filepath.Join(root, entry.Name()))
		if err != nil {
			return err
		}
		if len(componentEntries) != len(names) {
			return errors.New("region object has unexpected component files")
		}
		for _, componentEntry := range componentEntries {
			info, err := componentEntry.Info()
			if err != nil {
				return err
			}
			if _, ok := names[componentEntry.Name()]; !ok || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
				return errors.New("region object contains an unexpected or non-regular file")
			}
		}
	}
	return nil
}

func floorDiv(value, divisor int64) int64 {
	quotient := value / divisor
	if value%divisor < 0 {
		quotient--
	}
	return quotient
}
