package sftpstore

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
	"strings"
	"syscall"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
)

func ensureRemoteDirs(remote remoteFS, target string) error {
	if !path.IsAbs(target) || path.Clean(target) != target {
		return errors.New("unsafe remote directory path")
	}
	current := ""
	for _, component := range strings.Split(strings.TrimPrefix(target, "/"), "/") {
		current = path.Join(current, component)
		if !strings.HasPrefix(current, "/") {
			current = "/" + current
		}
		info, err := remote.Lstat(current)
		if errors.Is(err, os.ErrNotExist) {
			if err := remote.Mkdir(current); err != nil {
				if _, statErr := remote.Lstat(current); statErr != nil {
					return err
				}
			}
			info, err = remote.Lstat(current)
		}
		if err != nil {
			return err
		}
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return errors.New("remote path component is not a real directory")
		}
	}
	return nil
}

func verifyRemoteDirs(remote remoteFS, target string) error {
	if !path.IsAbs(target) || path.Clean(target) != target || target == "/" {
		return errors.New("unsafe remote root")
	}
	current := ""
	for _, component := range strings.Split(strings.TrimPrefix(target, "/"), "/") {
		current = path.Join(current, component)
		if !strings.HasPrefix(current, "/") {
			current = "/" + current
		}
		info, err := remote.Lstat(current)
		if err != nil {
			return err
		}
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return errors.New("remote root contains a non-directory or symlink")
		}
	}
	return nil
}

func uploadFile(ctx context.Context, remote remoteFS, sourcePath, destination string, expected objectstore.File) error {
	fd, err := syscall.Open(sourcePath, syscall.O_RDONLY|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	source := os.NewFile(uintptr(fd), sourcePath)
	defer source.Close()
	before, err := source.Stat()
	if err != nil {
		return err
	}
	if !before.Mode().IsRegular() || before.Size() != expected.RawBytes {
		return errors.New("source file no longer matches the region manifest")
	}
	if uint32(before.Mode().Perm())&0777 != expected.Mode&0777 {
		return errors.New("source file permissions changed after manifest scan")
	}
	output, err := remote.Create(destination)
	if err != nil {
		return err
	}
	copyErr := copyAndHash(ctx, output, source, expected.RawBytes, expected.SHA256)
	if copyErr == nil {
		copyErr = remote.Chmod(destination, os.FileMode(expected.Mode&0777))
	}
	if copyErr == nil {
		copyErr = remote.Chtimes(destination, expected.ModTime, expected.ModTime)
	}
	if copyErr == nil {
		copyErr = output.Sync()
	}
	closeErr := output.Close()
	if copyErr != nil {
		return copyErr
	}
	if closeErr != nil {
		return closeErr
	}
	after, err := source.Stat()
	if err != nil {
		return err
	}
	if !os.SameFile(before, after) || before.Size() != after.Size() || !before.ModTime().Equal(after.ModTime()) {
		return errors.New("source file changed during SFTP transfer")
	}
	return nil
}

func writeRemoteManifest(remote remoteFS, destination string, manifest objectstore.Manifest) error {
	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	output, err := remote.Create(destination)
	if err != nil {
		return err
	}
	count, writeErr := output.Write(data)
	if writeErr == nil && count != len(data) {
		writeErr = io.ErrShortWrite
	}
	if writeErr == nil {
		writeErr = output.Sync()
	}
	closeErr := output.Close()
	if writeErr != nil {
		return writeErr
	}
	return closeErr
}

func verifyRemote(ctx context.Context, remote remoteFS, root string, key index.Key) (objectstore.Manifest, error) {
	info, err := remote.Lstat(root)
	if err != nil {
		return objectstore.Manifest{}, err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return objectstore.Manifest{}, errors.New("Tier 2 region object is not a real directory")
	}
	manifestInfo, err := remote.Lstat(path.Join(root, "manifest.json"))
	if err != nil {
		return objectstore.Manifest{}, err
	}
	if !manifestInfo.Mode().IsRegular() || manifestInfo.Mode()&os.ModeSymlink != 0 || manifestInfo.Size() <= 0 || manifestInfo.Size() > 4<<20 {
		return objectstore.Manifest{}, errors.New("Tier 2 manifest is not a bounded regular file")
	}
	manifestFile, err := remote.Open(path.Join(root, "manifest.json"))
	if err != nil {
		return objectstore.Manifest{}, err
	}
	data, readErr := io.ReadAll(io.LimitReader(manifestFile, (4<<20)+1))
	closeErr := manifestFile.Close()
	if readErr != nil {
		return objectstore.Manifest{}, readErr
	}
	if closeErr != nil {
		return objectstore.Manifest{}, closeErr
	}
	if len(data) == 0 || len(data) > 4<<20 {
		return objectstore.Manifest{}, errors.New("Tier 2 manifest exceeds its size limit")
	}
	decoder := json.NewDecoder(strings.NewReader(string(data)))
	decoder.DisallowUnknownFields()
	var manifest objectstore.Manifest
	if err := decoder.Decode(&manifest); err != nil {
		return objectstore.Manifest{}, err
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return objectstore.Manifest{}, errors.New("Tier 2 manifest has trailing JSON")
		}
		return objectstore.Manifest{}, err
	}
	if err := validateManifest(manifest, key); err != nil {
		return objectstore.Manifest{}, err
	}
	entries, err := remote.ReadDir(root)
	if err != nil {
		return objectstore.Manifest{}, err
	}
	expectedComponents := make(map[string]map[string]bool)
	for _, file := range manifest.Files {
		if expectedComponents[file.Component] == nil {
			expectedComponents[file.Component] = make(map[string]bool)
		}
		expectedComponents[file.Component][file.Filename] = true
	}
	if len(entries) != len(expectedComponents)+1 {
		return objectstore.Manifest{}, errors.New("Tier 2 object has unexpected top-level entries")
	}
	seenManifest := false
	for _, entry := range entries {
		if entry.Name() == "manifest.json" {
			if !entry.Mode().IsRegular() || entry.Mode()&os.ModeSymlink != 0 {
				return objectstore.Manifest{}, errors.New("Tier 2 manifest is not a regular file")
			}
			seenManifest = true
			continue
		}
		members, ok := expectedComponents[entry.Name()]
		if !ok || !entry.IsDir() || entry.Mode()&os.ModeSymlink != 0 {
			return objectstore.Manifest{}, errors.New("Tier 2 object has an unexpected component directory")
		}
		componentPath := path.Join(root, entry.Name())
		children, err := remote.ReadDir(componentPath)
		if err != nil {
			return objectstore.Manifest{}, err
		}
		if len(children) != len(members) {
			return objectstore.Manifest{}, errors.New("Tier 2 component has unexpected members")
		}
		for _, child := range children {
			if !members[child.Name()] || !child.Mode().IsRegular() || child.Mode()&os.ModeSymlink != 0 {
				return objectstore.Manifest{}, errors.New("Tier 2 component contains an unexpected file")
			}
			delete(members, child.Name())
		}
		if len(members) != 0 {
			return objectstore.Manifest{}, errors.New("Tier 2 component is missing a manifest member")
		}
	}
	if !seenManifest {
		return objectstore.Manifest{}, errors.New("Tier 2 object manifest is missing")
	}
	for _, expected := range manifest.Files {
		if err := ctx.Err(); err != nil {
			return objectstore.Manifest{}, err
		}
		filename := path.Join(root, expected.Component, expected.Filename)
		if err := verifyRemoteFile(ctx, remote, filename, expected); err != nil {
			return objectstore.Manifest{}, fmt.Errorf("verify %s/%s: %w", expected.Component, expected.Filename, err)
		}
	}
	return manifest, nil
}

// inspectRemoteForRemoval validates the manifest and every remaining member,
// while allowing expected members to be absent after an interrupted cleanup.
func inspectRemoteForRemoval(ctx context.Context, remote remoteFS, root string, key index.Key) (objectstore.Manifest, map[string]bool, bool, error) {
	info, err := remote.Lstat(root)
	if errors.Is(err, os.ErrNotExist) {
		return objectstore.Manifest{}, nil, true, nil
	}
	if err != nil {
		return objectstore.Manifest{}, nil, false, err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return objectstore.Manifest{}, nil, false, errors.New("Tier 2 region object is not a real directory")
	}
	entries, err := remote.ReadDir(root)
	if err != nil {
		return objectstore.Manifest{}, nil, false, err
	}
	if len(entries) == 0 {
		return objectstore.Manifest{}, nil, true, nil
	}
	manifestInfo, err := remote.Lstat(path.Join(root, "manifest.json"))
	if err != nil {
		return objectstore.Manifest{}, nil, false, errors.New("Tier 2 manifest is missing during interrupted cleanup")
	}
	if !manifestInfo.Mode().IsRegular() || manifestInfo.Mode()&os.ModeSymlink != 0 || manifestInfo.Size() <= 0 || manifestInfo.Size() > 4<<20 {
		return objectstore.Manifest{}, nil, false, errors.New("Tier 2 manifest is not a bounded regular file")
	}
	manifestFile, err := remote.Open(path.Join(root, "manifest.json"))
	if err != nil {
		return objectstore.Manifest{}, nil, false, err
	}
	data, readErr := io.ReadAll(io.LimitReader(manifestFile, (4<<20)+1))
	closeErr := manifestFile.Close()
	if readErr != nil || closeErr != nil {
		return objectstore.Manifest{}, nil, false, errors.Join(readErr, closeErr)
	}
	if len(data) == 0 || len(data) > 4<<20 {
		return objectstore.Manifest{}, nil, false, errors.New("Tier 2 manifest exceeds its size limit")
	}
	decoder := json.NewDecoder(strings.NewReader(string(data)))
	decoder.DisallowUnknownFields()
	var manifest objectstore.Manifest
	if err := decoder.Decode(&manifest); err != nil {
		return objectstore.Manifest{}, nil, false, err
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return objectstore.Manifest{}, nil, false, errors.New("Tier 2 manifest has trailing JSON")
		}
		return objectstore.Manifest{}, nil, false, err
	}
	if err := validateManifest(manifest, key); err != nil {
		return objectstore.Manifest{}, nil, false, err
	}
	components := make(map[string]map[string]bool)
	for _, file := range manifest.Files {
		if components[file.Component] == nil {
			components[file.Component] = make(map[string]bool)
		}
		components[file.Component][file.Filename] = true
	}
	seen := make(map[string]bool, len(manifest.Files)+len(components)+1)
	for _, entry := range entries {
		if entry.Name() == "manifest.json" {
			if !entry.Mode().IsRegular() || entry.Mode()&os.ModeSymlink != 0 {
				return objectstore.Manifest{}, nil, false, errors.New("Tier 2 manifest is not a regular file")
			}
			seen["manifest.json"] = true
			continue
		}
		members, ok := components[entry.Name()]
		if !ok || !entry.IsDir() || entry.Mode()&os.ModeSymlink != 0 {
			return objectstore.Manifest{}, nil, false, errors.New("Tier 2 object has an unexpected component directory")
		}
		seen[entry.Name()] = true
		children, err := remote.ReadDir(path.Join(root, entry.Name()))
		if err != nil {
			return objectstore.Manifest{}, nil, false, err
		}
		for _, child := range children {
			if !members[child.Name()] || !child.Mode().IsRegular() || child.Mode()&os.ModeSymlink != 0 {
				return objectstore.Manifest{}, nil, false, errors.New("Tier 2 component contains an unexpected file")
			}
			seen[entry.Name()+"/"+child.Name()] = true
		}
	}
	if !seen["manifest.json"] {
		return objectstore.Manifest{}, nil, false, errors.New("Tier 2 manifest is missing")
	}
	present := make(map[string]bool, len(manifest.Files))
	for _, file := range manifest.Files {
		name := file.Component + "/" + file.Filename
		if !seen[name] {
			continue
		}
		if err := ctx.Err(); err != nil {
			return objectstore.Manifest{}, nil, false, err
		}
		if err := verifyRemoteFile(ctx, remote, path.Join(root, name), file); err != nil {
			return objectstore.Manifest{}, nil, false, fmt.Errorf("verify remaining %s: %w", name, err)
		}
		present[name] = true
	}
	return manifest, present, false, nil
}

func verifyRemoteFile(ctx context.Context, remote remoteFS, filename string, expected objectstore.File) error {
	info, err := remote.Lstat(filename)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Size() != expected.RawBytes || uint32(info.Mode().Perm())&0777 != expected.Mode&0777 || info.ModTime().Unix() != expected.ModTime.Unix() {
		return errors.New("Tier 2 member metadata differs from the manifest")
	}
	file, err := remote.Open(filename)
	if err != nil {
		return err
	}
	opened, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return err
	}
	if !opened.Mode().IsRegular() || opened.Size() != expected.RawBytes || uint32(opened.Mode().Perm())&0777 != expected.Mode&0777 || opened.ModTime().Unix() != expected.ModTime.Unix() {
		_ = file.Close()
		return errors.New("opened Tier 2 member metadata differs from the manifest")
	}
	copyErr := copyAndHash(ctx, io.Discard, file, expected.RawBytes, expected.SHA256)
	after, statErr := file.Stat()
	closeErr := file.Close()
	if copyErr != nil {
		return copyErr
	}
	if statErr != nil {
		return statErr
	}
	if closeErr != nil {
		return closeErr
	}
	if opened.Size() != after.Size() || !opened.ModTime().Equal(after.ModTime()) {
		return errors.New("Tier 2 member changed during verification")
	}
	return nil
}

func copyAndHash(ctx context.Context, destination io.Writer, source io.Reader, size int64, expectedHash string) error {
	hash := sha256.New()
	writer := io.MultiWriter(destination, hash)
	buffer := make([]byte, 1<<20)
	var total int64
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		count, err := source.Read(buffer)
		if count > 0 {
			total += int64(count)
			if total > size {
				return errors.New("file is larger than its manifest size")
			}
			written, writeErr := writer.Write(buffer[:count])
			if writeErr != nil {
				return writeErr
			}
			if written != count {
				return io.ErrShortWrite
			}
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
	}
	if total != size || hex.EncodeToString(hash.Sum(nil)) != strings.ToLower(expectedHash) {
		return errors.New("file size or SHA-256 does not match the manifest")
	}
	return nil
}

func downloadFile(ctx context.Context, source remoteFile, destination string, expected objectstore.File) error {
	output, err := os.OpenFile(destination, os.O_WRONLY|os.O_CREATE|os.O_EXCL, os.FileMode(expected.Mode&0777))
	if err != nil {
		return err
	}
	copyErr := copyAndHash(ctx, output, source, expected.RawBytes, expected.SHA256)
	if copyErr == nil {
		copyErr = output.Sync()
	}
	closeErr := output.Close()
	if copyErr != nil {
		return copyErr
	}
	if closeErr != nil {
		return closeErr
	}
	if err := os.Chmod(destination, os.FileMode(expected.Mode)&0777); err != nil {
		return err
	}
	return os.Chtimes(destination, expected.ModTime, expected.ModTime)
}

func writeLocalManifest(root string, manifest objectstore.Manifest) error {
	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	file, err := os.OpenFile(pathJoinLocal(root, "manifest.json"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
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

func ensureLocalDir(root string) error {
	if !path.IsAbs(root) || path.Clean(root) != root || root == "/" {
		return errors.New("local staging directory must be a clean absolute path below root")
	}
	current := ""
	for _, component := range strings.Split(strings.TrimPrefix(root, "/"), "/") {
		current = path.Join(current, component)
		if !strings.HasPrefix(current, "/") {
			current = "/" + current
		}
		info, err := os.Lstat(current)
		if errors.Is(err, os.ErrNotExist) {
			if err := os.Mkdir(current, 0700); err != nil && !errors.Is(err, os.ErrExist) {
				return err
			}
			info, err = os.Lstat(current)
		}
		if err != nil {
			return err
		}
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return errors.New("local staging path contains a non-directory or symlink")
		}
	}
	return nil
}
