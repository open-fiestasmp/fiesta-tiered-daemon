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
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/localspace"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/osquota"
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
	Chmod(string, os.FileMode) error
	Chtimes(string, time.Time, time.Time) error
	Close() error
}

type openRemote func(context.Context) (remoteFS, error)

// UploadHeadroomBytes is retained for manifests and staging metadata.
const UploadHeadroomBytes uint64 = 1 << 20

type regionLock struct {
	gate chan struct{}
	refs int
}

type regionLockID struct {
	authority string
	root      string
	key       index.Key
}

var regionLocks = struct {
	sync.Mutex
	locks map[regionLockID]*regionLock
}{locks: make(map[regionLockID]*regionLock)}

var uploadGate = make(chan struct{}, 1)

type Store struct {
	root         string
	authority    string
	quotaConfig  *sftptransport.Config
	accountRoot  string
	open         openRemote
	stream       func(context.Context, index.Key) (readBundle, error)
	minFreeBytes int64
	tier2Limits  index.Tier2Limits
}

func New(config sftptransport.Config, accountRoot string) (*Store, error) {
	return NewWithLimit(config, accountRoot, 0)
}

func NewWithLimit(config sftptransport.Config, accountRoot string, hardLimit int64) (*Store, error) {
	limits, err := index.Tier2LimitsFor(hardLimit)
	if err != nil {
		return nil, err
	}
	if err := config.Validate(); err != nil {
		return nil, err
	}
	if !path.IsAbs(accountRoot) || path.Clean(accountRoot) != accountRoot || accountRoot == "/" ||
		(config.Root != accountRoot && !strings.HasPrefix(config.Root, accountRoot+"/")) {
		return nil, errors.New("account subvolume must contain the Tier 2 root")
	}
	store := newStore(config.Root, func(ctx context.Context) (remoteFS, error) {
		session, err := sftptransport.Dial(ctx, config)
		if err != nil {
			return nil, err
		}
		return &sftpFS{session: session}, nil
	})
	store.minFreeBytes = 15 << 30
	store.tier2Limits = limits
	store.authority = config.Authority()
	store.quotaConfig, store.accountRoot = &config, accountRoot
	if config.QuotaVolumeImage != "" {
		store.stream = func(ctx context.Context, key index.Key) (readBundle, error) {
			return openBundleStream(ctx, config, accountRoot, limits.Hard, key)
		}
	}
	return store, nil
}

// RemoteLocation binds a quota proof to the same host and root as this store.
func (s *Store) RemoteLocation() (string, string, string) {
	return s.authority, s.root, s.accountRoot
}

// CheckStaging checks for abandoned uploads before any writers start.
func (s *Store) CheckStaging(ctx context.Context) error {
	remote, err := s.connect(ctx)
	if err != nil {
		return err
	}
	defer remote.Close()
	stage := path.Join(s.root, ".staging")
	info, err := remote.Lstat(stage)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return errors.New("Tier 2 staging directory is unavailable or unsafe")
	}
	entries, err := remote.ReadDir(stage)
	if err != nil {
		return err
	}
	if len(entries) != 0 {
		return errors.New("Tier 2 staging is not empty; review interrupted uploads before continuing")
	}
	return nil
}

func newStore(root string, open openRemote) *Store {
	limits, _ := index.Tier2LimitsFor(0)
	return &Store{root: root, open: open, tier2Limits: limits}
}

func (s *Store) Put(ctx context.Context, dimensionRoot string, key index.Key) (result objectstore.Manifest, err error) {
	return s.PutBounded(ctx, dimensionRoot, key, 0)
}

// PutBounded rejects a bundle over maxBytes before creating remote staging.
// A zero limit leaves the ordinary quota checks in charge.
func (s *Store) PutBounded(ctx context.Context, dimensionRoot string, key index.Key, maxBytes int64) (result objectstore.Manifest, err error) {
	if maxBytes < 0 {
		return objectstore.Manifest{}, errors.New("negative bundle limit")
	}
	if err := validKey(key); err != nil {
		return objectstore.Manifest{}, err
	}
	unlock, err := s.lock(ctx, key)
	if err != nil {
		return objectstore.Manifest{}, err
	}
	defer unlock()
	var files []index.BundleFile
	if maxBytes > 0 {
		files, err = bundle.ScanRegionBounded(ctx, dimensionRoot, key, maxBytes)
	} else {
		files, err = bundle.ScanRegion(ctx, dimensionRoot, key)
	}
	if err != nil {
		return objectstore.Manifest{}, err
	}
	manifest, err := makeManifest(key, files)
	if err != nil {
		return objectstore.Manifest{}, err
	}
	if maxBytes > 0 && manifest.RawBytes > maxBytes {
		return objectstore.Manifest{}, errors.New("region bundle exceeds the requested limit")
	}
	remote, err := s.connect(ctx)
	if err != nil {
		return objectstore.Manifest{}, err
	}
	defer remote.Close()
	select {
	case uploadGate <- struct{}{}:
		defer func() { <-uploadGate }()
	case <-ctx.Done():
		return objectstore.Manifest{}, ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return objectstore.Manifest{}, err
	}
	final := s.objectPath(key)
	if _, err := s.checkedObjectPath(remote, key); err == nil {
		existing, verifyErr := verifyRemote(ctx, remote, final, key)
		if verifyErr != nil {
			return objectstore.Manifest{}, verifyErr
		}
		if existing.BundleSHA256 != manifest.BundleSHA256 {
			return objectstore.Manifest{}, errors.New("a different Tier 2 object already exists")
		}
		return existing, nil
	} else if !errors.Is(err, objectstore.ErrObjectAbsent) {
		return objectstore.Manifest{}, err
	}
	if s.quotaConfig != nil {
		proof, err := osquota.CollectRemoteQuota(ctx, *s.quotaConfig, s.accountRoot, s.tier2Limits.Hard)
		if err != nil {
			return objectstore.Manifest{}, fmt.Errorf("verify remote quota before upload: %w", err)
		}
		budget := s.tier2Limits.High - int64(UploadHeadroomBytes)
		if proof.Authority() != s.authority || proof.TierRoot() != s.root || proof.Path() != s.accountRoot ||
			proof.UsedBytes() > budget || proof.ExternalBytes() > budget-proof.UsedBytes() ||
			manifest.RawBytes > budget-proof.UsedBytes()-proof.ExternalBytes() {
			return objectstore.Manifest{}, errors.New("remote quota does not cover this upload")
		}
	}
	if err := s.ensureDirs(remote, path.Dir(final)); err != nil {
		return objectstore.Manifest{}, err
	}
	stageName, err := randomStageName()
	if err != nil {
		return objectstore.Manifest{}, err
	}
	stage := path.Join(s.root, ".staging", stageName)
	if err := s.ensureDirs(remote, path.Dir(stage)); err != nil {
		return objectstore.Manifest{}, err
	}
	// A previous process may have stopped during upload. Do not discard its
	// data or start another upload until the staging directory is reviewed.
	entries, err := remote.ReadDir(path.Dir(stage))
	if err != nil {
		return objectstore.Manifest{}, fmt.Errorf("inspect Tier 2 staging: %w", err)
	}
	if len(entries) != 0 {
		return objectstore.Manifest{}, errors.New("Tier 2 staging is not empty; review interrupted uploads before continuing")
	}
	freePath := s.root
	if s.quotaConfig != nil && s.quotaConfig.QuotaVolumeImage != "" {
		freePath = path.Dir(s.quotaConfig.QuotaVolumeImage)
	}
	freeBytes, err := remote.FreeBytes(freePath)
	if err != nil {
		return objectstore.Manifest{}, fmt.Errorf("measure Tier 2 free space: %w", err)
	}
	if s.minFreeBytes < 0 || manifest.RawBytes < 0 {
		return objectstore.Manifest{}, errors.New("Tier 2 reserve or bundle size is invalid")
	}
	required := uint64(manifest.RawBytes)
	reserve := uint64(s.minFreeBytes)
	if required > ^uint64(0)-reserve-UploadHeadroomBytes {
		return objectstore.Manifest{}, errors.New("Tier 2 upload size overflows free-space accounting")
	}
	required += reserve + UploadHeadroomBytes
	if freeBytes < required {
		return objectstore.Manifest{}, errors.New("Tier 2 disk reserve blocks upload")
	}
	if s.quotaConfig != nil && s.quotaConfig.QuotaVolumeImage != "" {
		volumeFree, err := remote.FreeBytes(s.root)
		if err != nil || volumeFree < uint64(manifest.RawBytes)+UploadHeadroomBytes {
			return objectstore.Manifest{}, errors.New("Tier 2 volume space blocks upload")
		}
	}
	if err := remote.Mkdir(stage); err != nil {
		return objectstore.Manifest{}, err
	}
	// Keep interrupted uploads for guarded startup recovery. The manifest must
	// exist before any member is written so recovery can identify the source.
	if err := writeRemoteManifest(remote, path.Join(stage, "manifest.json"), manifest); err != nil {
		return objectstore.Manifest{}, fmt.Errorf("write Tier 2 stage manifest; review incomplete stage: %w", err)
	}
	components := make(map[string]bool)
	for _, file := range manifest.Files {
		if components[file.Component] {
			continue
		}
		componentDir := path.Join(stage, file.Component)
		if err := s.ensureDirs(remote, componentDir); err != nil {
			return objectstore.Manifest{}, err
		}
		components[file.Component] = true
	}
	if err := forEachFile(ctx, manifest.Files, func(ctx context.Context, file objectstore.File) error {
		err := uploadFile(ctx, remote, pathJoinLocal(dimensionRoot, file.Component, file.Filename),
			path.Join(stage, file.Component, file.Filename), file)
		if err != nil {
			return fmt.Errorf("upload %s/%s: %w", file.Component, file.Filename, err)
		}
		return nil
	}); err != nil {
		return objectstore.Manifest{}, err
	}
	checked, err := verifyRemote(ctx, remote, stage, key)
	if err != nil {
		return objectstore.Manifest{}, err
	}
	if checked.BundleSHA256 != manifest.BundleSHA256 {
		return objectstore.Manifest{}, errors.New("Tier 2 stage hash differs from source bundle")
	}
	var current []index.BundleFile
	if maxBytes > 0 {
		current, err = bundle.ScanRegionBounded(ctx, dimensionRoot, key, maxBytes)
	} else {
		current, err = bundle.ScanRegion(ctx, dimensionRoot, key)
	}
	if err != nil {
		return objectstore.Manifest{}, err
	}
	unchanged, err := makeManifest(key, current)
	if err != nil || unchanged.BundleSHA256 != manifest.BundleSHA256 {
		return objectstore.Manifest{}, errors.New("source region changed during SFTP transfer")
	}
	if err := remote.Rename(stage, final); err != nil {
		if _, statErr := remote.Lstat(final); statErr == nil {
			// A lost rename acknowledgement is safe to retry through recovery.
			// Leave any surviving stage intact for the guarded cleanup path.
			if existing, verifyErr := verifyRemote(ctx, remote, final, key); verifyErr == nil && existing.BundleSHA256 == manifest.BundleSHA256 {
				if _, stageErr := remote.Lstat(stage); errors.Is(stageErr, os.ErrNotExist) {
					return existing, nil
				}
			}
		}
		return objectstore.Manifest{}, err
	}
	committed, err := verifyRemote(ctx, remote, final, key)
	if err != nil {
		return objectstore.Manifest{}, err
	}
	return committed, nil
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
	root, err := s.checkedObjectPath(remote, key)
	if err != nil {
		return objectstore.Manifest{}, err
	}
	manifest, err := verifyRemote(ctx, remote, root, key)
	if err != nil {
		return objectstore.Manifest{}, err
	}
	if manifest.BundleSHA256 != strings.ToLower(expected) {
		return objectstore.Manifest{}, errors.New("Tier 2 bundle hash does not match the trusted index")
	}
	return manifest, nil
}

func (s *Store) Fetch(ctx context.Context, key index.Key, stagingRoot, expected string, ledger *localspace.Ledger) (result objectstore.Prepared, err error) {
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
	// Recall only reads remote files. The trusted index and per-file hashes
	// authenticate the downloaded bytes without a second quota probe.
	var manifest objectstore.Manifest
	var download func(string) error
	if s.stream != nil {
		stream, err := s.stream(ctx, key)
		if err != nil {
			return objectstore.Prepared{}, err
		}
		defer stream.Close()
		manifest, err = readStreamManifest(stream, key)
		if err != nil {
			return objectstore.Prepared{}, err
		}
		download = func(destination string) error {
			if err := downloadStream(ctx, stream, destination, manifest.Files); err != nil {
				return err
			}
			return stream.Wait()
		}
	} else {
		remote, err := s.openChecked(ctx)
		if err != nil {
			return objectstore.Prepared{}, err
		}
		defer remote.Close()
		remoteDir, err := s.checkedObjectDescendants(remote, key)
		if err != nil {
			return objectstore.Prepared{}, err
		}
		manifest, err = inspectRemote(ctx, remote, remoteDir, key)
		if err != nil {
			return objectstore.Prepared{}, err
		}
		download = func(destination string) error {
			return downloadMembers(ctx, remote, remoteDir, destination, manifest.Files)
		}
	}
	if manifest.BundleSHA256 != strings.ToLower(expected) {
		return objectstore.Prepared{}, errors.New("Tier 2 bundle hash does not match the trusted index")
	}
	if ledger == nil || ledger.MinFree() < uint64(s.minFreeBytes) || s.minFreeBytes < 0 {
		return objectstore.Prepared{}, errors.New("local disk reserve ledger is missing or too small")
	}
	size, err := localspace.StageSize(manifest.RawBytes, len(manifest.Files))
	if err != nil {
		return objectstore.Prepared{}, err
	}
	stage, err := ledger.NewStage(ctx, stagingRoot, size, localspace.Reference{
		Source: "tier2", Dimension: key.Dimension, RegionX: key.RegionX, RegionZ: key.RegionZ,
		BundleSHA256: manifest.BundleSHA256,
	})
	if err != nil {
		return objectstore.Prepared{}, err
	}
	prepared := objectstore.NewPrepared(stage, manifest)
	failed := true
	defer func() {
		if failed {
			err = errors.Join(err, prepared.Cleanup())
		}
	}()
	if err := download(prepared.Path); err != nil {
		return objectstore.Prepared{}, err
	}
	if err := writeLocalManifest(prepared.Path, manifest); err != nil {
		return objectstore.Prepared{}, err
	}
	failed = false
	return prepared, nil
}

func (s *Store) RemoveVerified(ctx context.Context, key index.Key, expected string) (err error) {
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
	defer func() {
		if err == nil && s.quotaConfig != nil {
			err = osquota.SyncRemoteRemoval(ctx, *s.quotaConfig, s.root, s.objectPath(key), s.tier2Limits.Hard)
		}
	}()
	root, err := s.checkedObjectPath(remote, key)
	if errors.Is(err, objectstore.ErrObjectAbsent) {
		return nil
	}
	if err != nil {
		return err
	}
	manifest, err := verifyRemote(ctx, remote, root, key)
	if err != nil {
		inspection, inspectErr := inspectRemoteForRemoval(ctx, remote, root, key, expected)
		if inspectErr != nil {
			return errors.Join(err, inspectErr)
		}
		if !inspection.exists {
			return nil
		}
		if inspection.empty {
			return removeRemoteIfPresent(remote, root, true)
		}
		if !inspection.missing {
			return err
		}
		manifest = inspection.manifest
	}
	if manifest.BundleSHA256 != strings.ToLower(expected) {
		return errors.New("Tier 2 bundle hash does not match the trusted index")
	}
	for _, file := range manifest.Files {
		if err := removeRemoteIfPresent(remote, path.Join(root, file.Component, file.Filename), false); err != nil {
			return err
		}
	}
	components := make(map[string]bool)
	for _, file := range manifest.Files {
		components[file.Component] = true
	}
	for component := range components {
		if err := removeRemoteIfPresent(remote, path.Join(root, component), true); err != nil {
			return err
		}
	}
	if err := removeRemoteIfPresent(remote, path.Join(root, "manifest.json"), false); err != nil {
		return err
	}
	return removeRemoteIfPresent(remote, root, true)
}

func removeRemoteIfPresent(remote remoteFS, name string, directory bool) error {
	info, err := remote.Lstat(name)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if directory {
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return errors.New("refusing to remove a non-directory or symlink")
		}
		err = remote.RemoveDirectory(name)
	} else {
		if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			return errors.New("refusing to remove a non-regular file or symlink")
		}
		err = remote.Remove(name)
	}
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func (s *Store) connect(ctx context.Context) (remoteFS, error) {
	if s.open == nil || !path.IsAbs(s.root) || path.Clean(s.root) != s.root || s.root == "/" {
		return nil, errors.New("SFTP store is not configured")
	}
	var remote remoteFS
	var err error
	if s.quotaConfig != nil && s.quotaConfig.QuotaVolumeImage != "" {
		var session *sftptransport.Session
		session, err = osquota.DialVerifiedVolume(ctx, *s.quotaConfig, s.accountRoot, s.tier2Limits.Hard)
		if err != nil {
			return nil, fmt.Errorf("verify dedicated Tier 2 volume: %w", err)
		}
		remote = &sftpFS{session: session}
	} else {
		return s.openChecked(ctx)
	}
	if err != nil {
		return nil, err
	}
	if err := verifyRemoteDirs(remote, s.root); err != nil {
		_ = remote.Close()
		return nil, fmt.Errorf("Tier 2 root is unavailable or unsafe: %w", err)
	}
	return remote, nil
}

func (s *Store) openChecked(ctx context.Context) (remoteFS, error) {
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

// The connected store root has already been verified. Missing descendants
// mean absence, while symlinks and errors never authorize cleanup.
func (s *Store) checkedObjectPath(remote remoteFS, key index.Key) (string, error) {
	if s.quotaConfig != nil && s.quotaConfig.QuotaVolumeImage != "" {
		if err := verifyRemoteDirs(remote, s.root); err != nil {
			return "", errors.New("dedicated Tier 2 volume is unavailable")
		}
	}
	return s.checkedObjectDescendants(remote, key)
}

// The caller must have verified every component of the store root.
func (s *Store) checkedObjectDescendants(remote remoteFS, key index.Key) (string, error) {
	root := s.objectPath(key)
	for _, name := range []string{path.Join(s.root, "objects"), path.Dir(root), root} {
		info, err := remote.Lstat(name)
		if errors.Is(err, os.ErrNotExist) {
			return "", errors.Join(objectstore.ErrObjectAbsent, err)
		}
		if err != nil {
			return "", err
		}
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return "", errors.New("unsafe Tier 2 object directory")
		}
	}
	return root, nil
}

func (s *Store) ensureDirs(remote remoteFS, target string) error {
	if s.quotaConfig != nil && s.quotaConfig.QuotaVolumeImage != "" {
		return ensureDirsBelowRoot(remote, s.root, target)
	}
	return ensureRemoteDirs(remote, target)
}

func (s *Store) lock(ctx context.Context, key index.Key) (func(), error) {
	if s == nil || s.root == "" {
		return nil, errors.New("SFTP store is not initialized")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	id := regionLockID{authority: s.authority, root: s.root, key: key}
	regionLocks.Lock()
	lock := regionLocks.locks[id]
	if lock == nil {
		lock = &regionLock{gate: make(chan struct{}, 1)}
		regionLocks.locks[id] = lock
	}
	lock.refs++
	regionLocks.Unlock()
	releaseRef := func() {
		regionLocks.Lock()
		lock.refs--
		if lock.refs == 0 {
			delete(regionLocks.locks, id)
		}
		regionLocks.Unlock()
	}
	select {
	case lock.gate <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-lock.gate
			releaseRef()
			return nil, err
		}
		return func() {
			<-lock.gate
			releaseRef()
		}, nil
	case <-ctx.Done():
		releaseRef()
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
