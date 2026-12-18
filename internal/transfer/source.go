package transfer

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
)

type FilesystemSourceRemover struct{}

type sourceMember struct {
	file index.BundleFile
	dir  *os.File
	stat unix.Stat_t
}

// RemoveIfUnchanged removes the exact verified region bundle. The caller must
// hold the player, Paper/FUSE, and external-writer barriers for the whole call.
func (FilesystemSourceRemover) RemoveIfUnchanged(ctx context.Context, root string, key index.Key, expected []index.BundleFile, allowMissing bool) error {
	if !filepath.IsAbs(root) || len(expected) == 0 {
		return errors.New("absolute dimension root and bundle manifest are required")
	}
	if _, err := absolutePaths(root, expected); err != nil {
		return err
	}
	resolved, err := filepath.EvalSymlinks(root)
	if err != nil || filepath.Clean(resolved) != filepath.Clean(root) {
		return errors.New("dimension root cannot traverse symlinks")
	}
	rootFD, err := unix.Open(root, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	rootDir := os.NewFile(uintptr(rootFD), root)
	defer rootDir.Close()

	directories := make(map[string]*os.File, 3)
	defer func() {
		for _, dir := range directories {
			_ = dir.Close()
		}
	}()
	for _, component := range []string{"region", "entities", "poi"} {
		fd, err := unix.Openat(rootFD, component, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
		if errors.Is(err, unix.ENOENT) {
			continue
		}
		if err != nil {
			return fmt.Errorf("open %s directory: %w", component, err)
		}
		directories[component] = os.NewFile(uintptr(fd), filepath.Join(root, component))
	}

	wanted := make(map[string]index.BundleFile, len(expected))
	terrain := false
	for _, file := range expected {
		if !validSourceMember(key, file) {
			return errors.New("source manifest contains an invalid region member")
		}
		name := file.Component + "\x00" + file.Filename
		if _, exists := wanted[name]; exists {
			return errors.New("source manifest contains a duplicate region member")
		}
		wanted[name] = file
		if file.Component == "region" && file.Filename == fmt.Sprintf("r.%d.%d.mca", key.RegionX, key.RegionZ) {
			terrain = true
		}
	}
	if !terrain {
		return errors.New("source manifest is missing its terrain region file")
	}

	for component, dir := range directories {
		entries, err := dir.ReadDir(-1)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			member, err := bundle.IsRegionMember(entry.Name(), key)
			if err != nil {
				return err
			}
			if member {
				if _, ok := wanted[component+"\x00"+entry.Name()]; !ok {
					return fmt.Errorf("unexpected region member %s/%s prevents removal", component, entry.Name())
				}
			}
		}
	}

	var members []sourceMember
	for _, file := range expected {
		if err := ctx.Err(); err != nil {
			return err
		}
		dir := directories[file.Component]
		if dir == nil {
			if allowMissing {
				continue
			}
			return fmt.Errorf("source component directory %s is missing", file.Component)
		}
		fd, err := unix.Openat(int(dir.Fd()), file.Filename, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
		if errors.Is(err, unix.ENOENT) && allowMissing {
			continue
		}
		if err != nil {
			return fmt.Errorf("open source member %s/%s: %w", file.Component, file.Filename, err)
		}
		var before unix.Stat_t
		if err := unix.Fstat(fd, &before); err != nil {
			_ = unix.Close(fd)
			return err
		}
		if before.Mode&unix.S_IFMT != unix.S_IFREG || before.Size != file.RawBytes || before.Mode&0777 != file.Mode&0777 || !time.Unix(before.Mtim.Sec, before.Mtim.Nsec).Equal(file.ModTime) {
			_ = unix.Close(fd)
			return fmt.Errorf("source metadata changed for %s/%s", file.Component, file.Filename)
		}
		if err := verifySourceHash(ctx, fd, file.SHA256, before); err != nil {
			return fmt.Errorf("verify source member %s/%s: %w", file.Component, file.Filename, err)
		}
		members = append(members, sourceMember{file: file, dir: dir, stat: before})
	}
	if !allowMissing && len(members) != len(expected) {
		return errors.New("source bundle is incomplete")
	}

	for _, member := range members {
		if err := ctx.Err(); err != nil {
			return err
		}
		var current unix.Stat_t
		if err := unix.Fstatat(int(member.dir.Fd()), member.file.Filename, &current, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			if allowMissing && errors.Is(err, unix.ENOENT) {
				continue
			}
			return err
		}
		if !sameSourceStat(member.stat, current) {
			return fmt.Errorf("source member changed before unlink: %s/%s", member.file.Component, member.file.Filename)
		}
		if err := unix.Unlinkat(int(member.dir.Fd()), member.file.Filename, 0); err != nil {
			if allowMissing && errors.Is(err, unix.ENOENT) {
				continue
			}
			return fmt.Errorf("unlink source member %s/%s: %w", member.file.Component, member.file.Filename, err)
		}
		if err := unix.Fsync(int(member.dir.Fd())); err != nil {
			return fmt.Errorf("sync source directory %s after unlink: %w", member.file.Component, err)
		}
	}
	return nil
}

func validSourceMember(key index.Key, file index.BundleFile) bool {
	if (file.Component != "region" && file.Component != "entities" && file.Component != "poi") || file.RawBytes <= 0 || file.Mode&^0777 != 0 || !validHash(file.SHA256) || filepath.Base(file.Filename) != file.Filename || strings.ContainsAny(file.Filename, "/\\\x00") {
		return false
	}
	if strings.HasSuffix(file.Filename, ".mca") && file.RawBytes < 8192 {
		return false
	}
	member, err := bundle.IsRegionMember(file.Filename, key)
	return err == nil && member
}

func verifySourceHash(ctx context.Context, fd int, expectedHash string, before unix.Stat_t) error {
	file := os.NewFile(uintptr(fd), "region-source")
	if file == nil {
		return errors.New("could not open source descriptor")
	}
	defer file.Close()
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	hash := sha256.New()
	buffer := make([]byte, 1<<20)
	reader := io.LimitReader(file, before.Size)
	var readBytes int64
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		count, err := reader.Read(buffer)
		if count > 0 {
			_, _ = hash.Write(buffer[:count])
			readBytes += int64(count)
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
	}
	var after unix.Stat_t
	if err := unix.Fstat(fd, &after); err != nil {
		return err
	}
	if readBytes != before.Size || !sameSourceStat(before, after) || hex.EncodeToString(hash.Sum(nil)) != strings.ToLower(expectedHash) {
		return errors.New("source hash or file identity changed during verification")
	}
	return nil
}

func sameSourceStat(left, right unix.Stat_t) bool {
	return left.Dev == right.Dev && left.Ino == right.Ino && left.Mode == right.Mode && left.Size == right.Size && left.Mtim == right.Mtim && left.Ctim == right.Ctim
}
