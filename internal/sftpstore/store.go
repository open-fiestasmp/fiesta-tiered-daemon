package sftpstore

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/sftptransport"
)

type remoteFile interface {
	io.Reader
	io.Writer
	io.Closer
	Stat() (os.FileInfo, error)
	Sync() error
}

type remoteFS interface {
	FreeBytes(string) (uint64, error)
	Lstat(string) (os.FileInfo, error)
	ReadDir(string) ([]os.FileInfo, error)
	Mkdir(string) error
	Open(string) (remoteFile, error)
	Create(string) (remoteFile, error)
	Rename(string, string) error
	Remove(string) error
	RemoveDirectory(string) error
	RemoveAll(string) error
	Chmod(string, os.FileMode) error
	Chtimes(string, time.Time, time.Time) error
	Close() error
}

type openRemote func(context.Context) (remoteFS, error)

const uploadHeadroomBytes uint64 = 1 << 20
const fetchHeadroomBytes uint64 = 1 << 20

type Store struct {
	root          string
	open          openRemote
	minFreeBytes  int64
	freeBytes     func(string) (uint64, error)
	putMu         sync.Mutex
	fetchMu       sync.Mutex
	fetchReserved map[uint64]uint64
	mu            sync.Mutex
	locks         map[index.Key]chan struct{}
}

func New(config sftptransport.Config) (*Store, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}
	store := newStore(config.Root, func(ctx context.Context) (remoteFS, error) {
		session, err := sftptransport.Dial(ctx, config)
		if err != nil {
			return nil, err
		}
		return &sftpFS{session: session}, nil
	})
	store.minFreeBytes = 15 << 30
	return store, nil
}

func newStore(root string, open openRemote) *Store {
	return &Store{root: root, open: open, locks: make(map[index.Key]chan struct{}), fetchReserved: make(map[uint64]uint64), freeBytes: availableBytes}
}

func (s *Store) Put(ctx context.Context, dimensionRoot string, key index.Key) (objectstore.Manifest, error) {
	if err := validKey(key); err != nil {
		return objectstore.Manifest{}, err
	}
	unlock, err := s.lock(ctx, key)
	if err != nil {
		return objectstore.Manifest{}, err
	}
	defer unlock()
	files, err := bundle.ScanRegion(ctx, dimensionRoot, key)
	if err != nil {
		return objectstore.Manifest{}, err
	}
	manifest, err := makeManifest(key, files)
	if err != nil {
		return objectstore.Manifest{}, err
	}
	remote, err := s.connect(ctx)
	if err != nil {
		return objectstore.Manifest{}, err
	}
	defer remote.Close()
	s.putMu.Lock()
	defer s.putMu.Unlock()
	final := s.objectPath(key)
	if _, err := remote.Lstat(final); err == nil {
		existing, verifyErr := verifyRemote(ctx, remote, final, key)
		if verifyErr != nil {
			return objectstore.Manifest{}, verifyErr
		}
		if existing.BundleSHA256 != manifest.BundleSHA256 {
			return objectstore.Manifest{}, errors.New("a different Tier 2 object already exists")
		}
		return existing, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return objectstore.Manifest{}, err
	}
	if err := ensureRemoteDirs(remote, path.Dir(final)); err != nil {
		return objectstore.Manifest{}, err
	}
	stageName, err := randomStageName()
	if err != nil {
		return objectstore.Manifest{}, err
	}
	stage := path.Join(s.root, ".staging", stageName)
	if err := ensureRemoteDirs(remote, path.Dir(stage)); err != nil {
		return objectstore.Manifest{}, err
	}
	freeBytes, err := remote.FreeBytes(s.root)
	if err != nil {
		return objectstore.Manifest{}, fmt.Errorf("measure Tier 2 free space: %w", err)
	}
	if s.minFreeBytes < 0 || manifest.RawBytes < 0 {
		return objectstore.Manifest{}, errors.New("Tier 2 reserve or bundle size is invalid")
	}
	required := uint64(manifest.RawBytes)
	reserve := uint64(s.minFreeBytes)
	if required > ^uint64(0)-reserve-uploadHeadroomBytes {
		return objectstore.Manifest{}, errors.New("Tier 2 upload size overflows free-space accounting")
	}
	required += reserve + uploadHeadroomBytes
	if freeBytes < required {
		return objectstore.Manifest{}, errors.New("Tier 2 disk reserve blocks upload")
	}
	if err := remote.Mkdir(stage); err != nil {
		return objectstore.Manifest{}, err
	}
	keepStage := false
	defer func() {
		if !keepStage {
			_ = remote.RemoveAll(stage)
		}
	}()
	if err := uploadFiles(ctx, remote, dimensionRoot, stage, manifest.Files); err != nil {
		return objectstore.Manifest{}, err
	}
	if err := writeRemoteManifest(remote, path.Join(stage, "manifest.json"), manifest); err != nil {
		return objectstore.Manifest{}, err
	}
	checked, err := verifyRemote(ctx, remote, stage, key)
	if err != nil {
		return objectstore.Manifest{}, err
	}
	if checked.BundleSHA256 != manifest.BundleSHA256 {
		return objectstore.Manifest{}, errors.New("Tier 2 stage hash differs from source bundle")
	}
	current, err := bundle.ScanRegion(ctx, dimensionRoot, key)
	if err != nil {
		return objectstore.Manifest{}, err
	}
	unchanged, err := makeManifest(key, current)
	if err != nil || unchanged.BundleSHA256 != manifest.BundleSHA256 {
		return objectstore.Manifest{}, errors.New("source region changed during SFTP transfer")
	}
	if err := remote.Rename(stage, final); err != nil {
		if _, statErr := remote.Lstat(final); statErr == nil {
			if existing, verifyErr := verifyRemote(ctx, remote, final, key); verifyErr == nil && existing.BundleSHA256 == manifest.BundleSHA256 {
				return existing, nil
			}
		}
		return objectstore.Manifest{}, err
	}
	keepStage = true
	return checked, nil
}

func (s *Store) Verify(ctx context.Context, key index.Key, expected string) (objectstore.Manifest, error) {
	if err := validKey(key); err != nil {
		return objectstore.Manifest{}, err
	}
	if !validHash(expected) {
		return objectstore.Manifest{}, errors.New("trusted bundle SHA-256 is required")
	}
	unlock, err := s.lock(ctx, key)
	if err != nil {
		return objectstore.Manifest{}, err
	}
	defer unlock()
	remote, err := s.connect(ctx)
	if err != nil {
		return objectstore.Manifest{}, err
	}
	defer remote.Close()
	manifest, err := verifyRemote(ctx, remote, s.objectPath(key), key)
	if err != nil {
		return objectstore.Manifest{}, err
	}
	if manifest.BundleSHA256 != strings.ToLower(expected) {
		return objectstore.Manifest{}, errors.New("Tier 2 bundle hash does not match the trusted index")
	}
	return manifest, nil
}

func (s *Store) Fetch(ctx context.Context, key index.Key, stagingRoot, expected string) (objectstore.Prepared, error) {
	if err := validKey(key); err != nil {
		return objectstore.Prepared{}, err
	}
	if !validHash(expected) || !path.IsAbs(stagingRoot) {
		return objectstore.Prepared{}, errors.New("trusted bundle hash and absolute staging root are required")
	}
	unlock, err := s.lock(ctx, key)
	if err != nil {
		return objectstore.Prepared{}, err
	}
	defer unlock()
	remote, err := s.connect(ctx)
	if err != nil {
		return objectstore.Prepared{}, err
	}
	defer remote.Close()
	remoteDir := s.objectPath(key)
	layout, err := readRemoteLayout(ctx, remote, remoteDir, key)
	if err != nil {
		return objectstore.Prepared{}, err
	}
	manifest := layout.manifest
	if manifest.BundleSHA256 != strings.ToLower(expected) {
		return objectstore.Prepared{}, errors.New("Tier 2 bundle hash does not match the trusted index")
	}
	if err := ensureLocalDir(stagingRoot); err != nil {
		return objectstore.Prepared{}, err
	}
	device, err := localFilesystem(stagingRoot)
	if err != nil {
		return objectstore.Prepared{}, fmt.Errorf("identify local recall filesystem: %w", err)
	}
	free, err := s.freeBytes(stagingRoot)
	if err != nil {
		return objectstore.Prepared{}, fmt.Errorf("check local recall space: %w", err)
	}
	if s.minFreeBytes < 0 || manifest.RawBytes < 0 || uint64(manifest.RawBytes) > ^uint64(0)-fetchHeadroomBytes {
		return objectstore.Prepared{}, errors.New("local recall space requirement is invalid")
	}
	releaseFetch, err := s.reserveFetchSpace(device, free, uint64(manifest.RawBytes)+fetchHeadroomBytes)
	if err != nil {
		return objectstore.Prepared{}, fmt.Errorf("reserve local recall space: %w", err)
	}
	defer releaseFetch()
	stage, err := os.MkdirTemp(stagingRoot, ".fiesta-tier2-fetch-")
	if err != nil {
		return objectstore.Prepared{}, err
	}
	prepared := objectstore.Prepared{Path: stage, Manifest: manifest}
	failed := true
	defer func() {
		if failed {
			_ = prepared.Cleanup()
		}
	}()
	for _, file := range manifest.Files {
		if err := ctx.Err(); err != nil {
			return objectstore.Prepared{}, err
		}
		componentDir := pathJoinLocal(stage, file.Component)
		if err := os.Mkdir(componentDir, 0700); err != nil && !errors.Is(err, os.ErrExist) {
			return objectstore.Prepared{}, err
		}
		remotePath := path.Join(remoteDir, file.Component, file.Filename)
		info, ok := layout.members[path.Join(file.Component, file.Filename)]
		if !ok || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Size() != file.RawBytes {
			return objectstore.Prepared{}, errors.New("Tier 2 member is not the expected regular file")
		}
		remoteFile, err := remote.Open(remotePath)
		if err != nil {
			return objectstore.Prepared{}, err
		}
		if err := downloadFile(ctx, remoteFile, pathJoinLocal(componentDir, file.Filename), file); err != nil {
			_ = remoteFile.Close()
			return objectstore.Prepared{}, err
		}
		after, err := remoteFile.Stat()
		if err != nil {
			_ = remoteFile.Close()
			return objectstore.Prepared{}, err
		}
		if err := remoteFile.Close(); err != nil {
			return objectstore.Prepared{}, err
		}
		if !sameUsageFile(info, after) {
			return objectstore.Prepared{}, errors.New("Tier 2 member changed during fetch")
		}
	}
	if err := writeLocalManifest(stage, manifest); err != nil {
		return objectstore.Prepared{}, err
	}
	failed = false
	return prepared, nil
}

func (s *Store) reserveFetchSpace(device uint64, free, bytes uint64) (func(), error) {
	reserve := uint64(s.minFreeBytes)
	if bytes > ^uint64(0)-reserve {
		return nil, errors.New("local recall space requirement overflows")
	}
	needed := bytes + reserve

	s.fetchMu.Lock()
	reserved := s.fetchReserved[device]
	if needed > ^uint64(0)-reserved || free < needed+reserved {
		s.fetchMu.Unlock()
		return nil, errors.New("local disk reserve blocks Tier 2 recall")
	}
	s.fetchReserved[device] = reserved + bytes
	s.fetchMu.Unlock()

	return func() {
		s.fetchMu.Lock()
		remaining := s.fetchReserved[device] - bytes
		if remaining == 0 {
			delete(s.fetchReserved, device)
		} else {
			s.fetchReserved[device] = remaining
		}
		s.fetchMu.Unlock()
	}, nil
}

func localFilesystem(root string) (uint64, error) {
	info, err := os.Stat(root)
	if err != nil {
		return 0, err
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, errors.New("local filesystem device is unavailable")
	}
	return uint64(stat.Dev), nil
}

func (s *Store) RemoveVerified(ctx context.Context, key index.Key, expected string) error {
	if err := validKey(key); err != nil {
		return err
	}
	if !validHash(expected) {
		return errors.New("trusted bundle SHA-256 is required")
	}
	unlock, err := s.lock(ctx, key)
	if err != nil {
		return err
	}
	defer unlock()
	remote, err := s.connect(ctx)
	if err != nil {
		return err
	}
	defer remote.Close()
	root := s.objectPath(key)
	manifest, err := verifyRemote(ctx, remote, root, key)
	if err != nil {
		return err
	}
	if manifest.BundleSHA256 != strings.ToLower(expected) {
		return errors.New("Tier 2 bundle hash does not match the trusted index")
	}
	for _, file := range manifest.Files {
		if err := remote.Remove(path.Join(root, file.Component, file.Filename)); err != nil {
			return err
		}
	}
	components := make(map[string]bool)
	for _, file := range manifest.Files {
		components[file.Component] = true
	}
	for component := range components {
		if err := remote.RemoveDirectory(path.Join(root, component)); err != nil {
			return err
		}
	}
	if err := remote.Remove(path.Join(root, "manifest.json")); err != nil {
		return err
	}
	return remote.RemoveDirectory(root)
}

func (s *Store) connect(ctx context.Context) (remoteFS, error) {
	if s.open == nil || !path.IsAbs(s.root) || path.Clean(s.root) != s.root || s.root == "/" {
		return nil, errors.New("SFTP store is not configured")
	}
	remote, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	if err := verifyRemoteDirs(remote, s.root); err != nil {
		_ = remote.Close()
		return nil, fmt.Errorf("Tier 2 root is unavailable or unsafe: %w", err)
	}
	return remote, nil
}

func (s *Store) objectPath(key index.Key) string {
	return path.Join(s.root, "objects", key.Dimension, fmt.Sprintf("r.%d.%d", key.RegionX, key.RegionZ))
}

func (s *Store) lock(ctx context.Context, key index.Key) (func(), error) {
	s.mu.Lock()
	gate := s.locks[key]
	if gate == nil {
		gate = make(chan struct{}, 1)
		gate <- struct{}{}
		s.locks[key] = gate
	}
	s.mu.Unlock()
	select {
	case <-gate:
		return func() { gate <- struct{}{} }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func validKey(key index.Key) error {
	if key.Dimension != "overworld" && key.Dimension != "nether" && key.Dimension != "end" {
		return errors.New("invalid region dimension")
	}
	return nil
}

func makeManifest(key index.Key, files []index.BundleFile) (objectstore.Manifest, error) {
	manifest := objectstore.Manifest{Version: 1, Dimension: key.Dimension, RegionX: key.RegionX, RegionZ: key.RegionZ}
	for _, file := range files {
		manifest.Files = append(manifest.Files, objectstore.File{
			Component: file.Component,
			Filename:  file.Filename,
			RawBytes:  file.RawBytes,
			SHA256:    strings.ToLower(file.SHA256),
			Mode:      file.Mode & 0777,
			ModTime:   file.ModTime.UTC(),
		})
		if manifest.RawBytes > int64(^uint64(0)>>1)-file.RawBytes {
			return objectstore.Manifest{}, errors.New("region bundle size overflows int64")
		}
		manifest.RawBytes += file.RawBytes
	}
	sort.Slice(manifest.Files, func(i, j int) bool {
		if manifest.Files[i].Component == manifest.Files[j].Component {
			return manifest.Files[i].Filename < manifest.Files[j].Filename
		}
		return manifest.Files[i].Component < manifest.Files[j].Component
	})
	manifest.BundleSHA256 = index.BundleManifestHash(files)
	if err := validateManifest(manifest, key); err != nil {
		return objectstore.Manifest{}, err
	}
	return manifest, nil
}

func validateManifest(manifest objectstore.Manifest, key index.Key) error {
	if manifest.Version != 1 || manifest.Dimension != key.Dimension || manifest.RegionX != key.RegionX || manifest.RegionZ != key.RegionZ || len(manifest.Files) == 0 || len(manifest.Files) > 4096 {
		return errors.New("invalid Tier 2 manifest identity or member count")
	}
	var total int64
	var terrain bool
	for i, file := range manifest.Files {
		if file.Component != "region" && file.Component != "entities" && file.Component != "poi" || file.RawBytes <= 0 || file.Mode > 0777 || !validHash(file.SHA256) || path.Base(file.Filename) != file.Filename || strings.ContainsAny(file.Filename, "/\\\x00") {
			return errors.New("invalid Tier 2 manifest member")
		}
		if i > 0 {
			previous := manifest.Files[i-1]
			if previous.Component > file.Component || previous.Component == file.Component && previous.Filename >= file.Filename {
				return errors.New("Tier 2 manifest members are not uniquely ordered")
			}
		}
		belongs, err := bundle.IsRegionMember(file.Filename, key)
		if err != nil || !belongs {
			return errors.New("Tier 2 manifest member belongs to another region")
		}
		if file.Component == "region" && file.Filename == fmt.Sprintf("r.%d.%d.mca", key.RegionX, key.RegionZ) {
			terrain = true
		}
		if total > int64(^uint64(0)>>1)-file.RawBytes {
			return errors.New("Tier 2 manifest byte count overflows int64")
		}
		total += file.RawBytes
	}
	if !terrain || total != manifest.RawBytes || index.BundleManifestHash(toIndexFiles(manifest.Files)) != manifest.BundleSHA256 {
		return errors.New("Tier 2 manifest aggregate is inconsistent")
	}
	return nil
}

func toIndexFiles(files []objectstore.File) []index.BundleFile {
	result := make([]index.BundleFile, 0, len(files))
	for _, file := range files {
		result = append(result, index.BundleFile{Component: file.Component, Filename: file.Filename, RawBytes: file.RawBytes, SHA256: file.SHA256, Mode: file.Mode, ModTime: file.ModTime})
	}
	return result
}

func validHash(value string) bool {
	if len(value) != 64 {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}

func randomStageName() (string, error) {
	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(random[:]), nil
}

func pathJoinLocal(parts ...string) string { return path.Join(parts...) }

func availableBytes(root string) (uint64, error) {
	var stat unix.Statfs_t
	if err := unix.Statfs(root, &stat); err != nil {
		return 0, err
	}
	return stat.Bavail * uint64(stat.Bsize), nil
}
