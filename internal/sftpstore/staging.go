package sftpstore

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"strings"
	"syscall"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
)

func validStageName(name string) bool {
	if len(name) != 32 {
		return false
	}
	_, err := hex.DecodeString(name)
	return err == nil && name == strings.ToLower(name)
}

// UploadStages lists interrupted uploads. A nonempty stage must identify
// itself with a valid manifest. The caller must verify it against the index.
func (s *Store) UploadStages(ctx context.Context) ([]objectstore.UploadStage, error) {
	remote, err := s.connect(ctx)
	if err != nil {
		return nil, err
	}
	defer remote.Close()
	dir := path.Join(s.root, ".staging")
	info, err := remote.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, errors.New("Tier 2 staging directory is unavailable or unsafe")
	}
	entries, err := remote.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	// Uploads are serialized and refuse to start with a nonempty staging
	// directory. Multiple stages imply an uncoordinated writer.
	if len(entries) > 1 {
		return nil, errors.New("multiple Tier 2 stages require review")
	}
	var stages []objectstore.UploadStage
	for _, entry := range entries {
		if !validStageName(entry.Name()) || !entry.IsDir() || entry.Mode()&os.ModeSymlink != 0 {
			return nil, errors.New("unsafe Tier 2 stage requires review")
		}
		root := path.Join(dir, entry.Name())
		children, err := remote.ReadDir(root)
		if err != nil {
			return nil, err
		}
		stage := objectstore.UploadStage{Name: entry.Name(), Empty: len(children) == 0}
		if !stage.Empty {
			manifest, err := readStageManifest(remote, root)
			if err != nil {
				return nil, fmt.Errorf("read interrupted upload manifest: %w", err)
			}
			stage.Key = index.Key{Dimension: manifest.Dimension, RegionX: manifest.RegionX, RegionZ: manifest.RegionZ}
			stage.BundleSHA256 = manifest.BundleSHA256
		}
		stages = append(stages, stage)
	}
	return stages, nil
}

// DiscardUploadStage removes only verified members of an unpublished stage.
// The caller holds the offline writer barrier and has checked the durable
// index and reservation. The local source is checked again before deletion.
func (s *Store) DiscardUploadStage(ctx context.Context, stage objectstore.UploadStage, root string) error {
	if !validStageName(stage.Name) {
		return errors.New("invalid Tier 2 stage name")
	}
	if !stage.Empty {
		if err := validKey(stage.Key); err != nil || !validHash(stage.BundleSHA256) {
			return errors.New("invalid Tier 2 stage identity")
		}
		unlock, err := s.lock(ctx, stage.Key)
		if err != nil {
			return err
		}
		defer unlock()
	}
	select {
	case uploadGate <- struct{}{}:
		defer func() { <-uploadGate }()
	case <-ctx.Done():
		return ctx.Err()
	}
	remote, err := s.connect(ctx)
	if err != nil {
		return err
	}
	defer remote.Close()
	dir := path.Join(s.root, ".staging")
	if err := verifyRemoteDirs(remote, dir); err != nil {
		return err
	}
	stagePath := path.Join(dir, stage.Name)
	info, err := remote.Lstat(stagePath)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return errors.New("Tier 2 stage is unavailable or unsafe")
	}
	entries, err := remote.ReadDir(stagePath)
	if err != nil {
		return err
	}
	if stage.Empty {
		if len(entries) != 0 {
			return errors.New("Tier 2 stage is no longer empty")
		}
		return remote.RemoveDirectory(stagePath)
	}
	manifest, err := readRemoteManifest(remote, stagePath, stage.Key)
	if err != nil || manifest.BundleSHA256 != stage.BundleSHA256 {
		return errors.Join(errors.New("Tier 2 stage manifest changed"), err)
	}
	files, err := bundle.ScanRegion(ctx, root, stage.Key)
	if err != nil || index.BundleManifestHash(files) != stage.BundleSHA256 {
		return errors.Join(errors.New("local source differs from the staged bundle"), err)
	}
	expected, err := makeManifest(stage.Key, files)
	if err != nil {
		return err
	}
	// The aggregate hash covers each member and its metadata.
	if expected.BundleSHA256 != manifest.BundleSHA256 || expected.RawBytes != manifest.RawBytes {
		return errors.New("Tier 2 stage differs from the local source")
	}
	members := make(map[string]map[string]objectstore.File)
	for _, file := range expected.Files {
		if members[file.Component] == nil {
			members[file.Component] = make(map[string]objectstore.File)
		}
		members[file.Component][file.Filename] = file
	}
	var removeFiles, removeDirs []string
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.Name() == "manifest.json" {
			if !entry.Mode().IsRegular() || entry.Mode()&os.ModeSymlink != 0 {
				return errors.New("unsafe Tier 2 stage manifest")
			}
			continue
		}
		allowed, ok := members[entry.Name()]
		if !ok || !entry.IsDir() || entry.Mode()&os.ModeSymlink != 0 {
			return errors.New("unexpected Tier 2 stage component")
		}
		component := path.Join(stagePath, entry.Name())
		children, err := remote.ReadDir(component)
		if err != nil {
			return err
		}
		for _, child := range children {
			file, ok := allowed[child.Name()]
			if !ok || !child.Mode().IsRegular() || child.Mode()&os.ModeSymlink != 0 {
				return errors.New("unexpected Tier 2 stage member")
			}
			filename := path.Join(component, child.Name())
			if err := verifyStagePrefix(ctx, remote, filename, pathJoinLocal(root, file.Component, file.Filename), file.RawBytes); err != nil {
				return fmt.Errorf("verify interrupted member: %w", err)
			}
			removeFiles = append(removeFiles, filename)
		}
		removeDirs = append(removeDirs, component)
	}
	current, err := bundle.ScanRegion(ctx, root, stage.Key)
	if err != nil || index.BundleManifestHash(current) != stage.BundleSHA256 {
		return errors.Join(errors.New("local source changed during stage verification"), err)
	}
	for _, filename := range removeFiles {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := remote.Remove(filename); err != nil {
			return err
		}
	}
	for _, dir := range removeDirs {
		if err := remote.RemoveDirectory(dir); err != nil {
			return err
		}
	}
	if err := remote.Remove(path.Join(stagePath, "manifest.json")); err != nil {
		return err
	}
	return remote.RemoveDirectory(stagePath)
}

func verifyStagePrefix(ctx context.Context, remote remoteFS, name, sourcePath string, maxBytes int64) error {
	info, err := remote.Lstat(name)
	if err != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Size() < 0 || info.Size() > maxBytes {
		return errors.New("unsafe or oversized interrupted member")
	}
	fd, err := syscall.Open(sourcePath, syscall.O_RDONLY|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	source := os.NewFile(uintptr(fd), sourcePath)
	defer source.Close()
	local, err := source.Stat()
	if err != nil || !local.Mode().IsRegular() || local.Size() != maxBytes {
		return errors.New("local member changed")
	}
	file, err := remote.Open(name)
	if err != nil {
		return err
	}
	defer file.Close()
	opened, err := file.Stat()
	if err != nil || !opened.Mode().IsRegular() || opened.Size() != info.Size() {
		return errors.New("interrupted member changed")
	}
	left, right := make([]byte, 128<<10), make([]byte, 128<<10)
	for remaining := info.Size(); remaining > 0; {
		if err := ctx.Err(); err != nil {
			return err
		}
		n := int64(len(left))
		if remaining < n {
			n = remaining
		}
		if _, err := io.ReadFull(source, left[:n]); err != nil {
			return err
		}
		if _, err := io.ReadFull(file, right[:n]); err != nil {
			return err
		}
		if !bytes.Equal(left[:n], right[:n]) {
			return errors.New("interrupted member differs from the local source")
		}
		remaining -= n
	}
	after, err := file.Stat()
	if err != nil || after.Size() != opened.Size() || !after.ModTime().Equal(opened.ModTime()) {
		return errors.New("interrupted member changed during verification")
	}
	return nil
}
