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
	"sync"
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

func ensureDirsBelowRoot(remote remoteFS, root, target string) error {
	if !withinOrEqual(root, target) || path.Clean(target) != target {
		return errors.New("unsafe remote directory path")
	}
	if err := verifyRemoteDirs(remote, root); err != nil {
		return err
	}
	current := root
	for _, component := range strings.Split(strings.TrimPrefix(target, root+"/"), "/") {
		if target == root {
			break
		}
		current = path.Join(current, component)
		info, err := remote.Lstat(current)
		if errors.Is(err, os.ErrNotExist) {
			if err = remote.Mkdir(current); err != nil {
				return err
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
	if canonical, ok := remote.(interface{ RealPath(string) (string, error) }); ok {
		resolved, err := canonical.RealPath(target)
		if err != nil || resolved != target {
			return errors.New("remote root is missing or traverses a symlink")
		}
		info, err := remote.Lstat(target)
		if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return errors.New("remote root is not a real directory")
		}
		return nil
	}
	parts := strings.Split(strings.TrimPrefix(target, "/"), "/")
	paths := make([]string, len(parts))
	for i := range parts {
		paths[i] = "/" + strings.Join(parts[:i+1], "/")
	}
	errs := make([]error, len(paths))
	var workers sync.WaitGroup
	jobs := make(chan int)
	for range min(len(paths), 8) {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for i := range jobs {
				info, err := remote.Lstat(paths[i])
				if err == nil && (!info.IsDir() || info.Mode()&os.ModeSymlink != 0) {
					err = errors.New("remote root contains a non-directory or symlink")
				}
				errs[i] = err
			}
		}()
	}
	for i := range paths {
		jobs <- i
	}
	close(jobs)
	workers.Wait()
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

func uploadFile(ctx context.Context, remote remoteFS, sourcePath, destination string, expected objectstore.File) error {
	fd, err := syscall.Open(sourcePath, syscall.O_RDONLY|syscall.O_CLOEXEC|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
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

func readRemoteManifest(remote remoteFS, root string, key index.Key) (objectstore.Manifest, error) {
	manifest, err := readStageManifest(remote, root)
	if err != nil {
		return objectstore.Manifest{}, err
	}
	if err := validateManifest(manifest, key); err != nil {
		return objectstore.Manifest{}, err
	}
	return manifest, nil
}

func readStageManifest(remote remoteFS, root string) (objectstore.Manifest, error) {
	info, err := remote.Lstat(root)
	if err != nil {
		return objectstore.Manifest{}, err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return objectstore.Manifest{}, errors.New("Tier 2 region object is not a real directory")
	}
	return readManifestFile(remote, root)
}

func readManifestFile(remote remoteFS, root string) (objectstore.Manifest, error) {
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
	return decodeManifest(data)
}

func decodeManifest(data []byte) (objectstore.Manifest, error) {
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
	key := index.Key{Dimension: manifest.Dimension, RegionX: manifest.RegionX, RegionZ: manifest.RegionZ}
	if err := validKey(key); err != nil {
		return objectstore.Manifest{}, err
	}
	if err := validateManifest(manifest, key); err != nil {
		return objectstore.Manifest{}, err
	}
	return manifest, nil
}

// inspectRemote checks the manifest and directory structure without reading
// member contents. Callers must still hash every member they use.
func inspectRemote(ctx context.Context, remote remoteFS, root string, key index.Key) (objectstore.Manifest, error) {
	if err := ctx.Err(); err != nil {
		return objectstore.Manifest{}, err
	}
	info, err := remote.Lstat(root)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return objectstore.Manifest{}, errors.New("Tier 2 region object is not a real directory")
	}
	type listing struct {
		entries []os.FileInfo
		err     error
	}
	listed := make(chan listing, 1)
	go func() {
		entries, err := remote.ReadDir(root)
		listed <- listing{entries, err}
	}()
	manifest, manifestErr := readManifestFile(remote, root)
	result := <-listed
	if manifestErr != nil {
		return objectstore.Manifest{}, manifestErr
	}
	if err := validateManifest(manifest, key); err != nil {
		return objectstore.Manifest{}, err
	}
	if result.err != nil {
		return objectstore.Manifest{}, result.err
	}
	entries := result.entries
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
	type componentResult struct {
		name     string
		children []os.FileInfo
		err      error
	}
	names := make([]string, 0, len(expectedComponents))
	seenManifest := false
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return objectstore.Manifest{}, err
		}
		if entry.Name() == "manifest.json" {
			if !entry.Mode().IsRegular() || entry.Mode()&os.ModeSymlink != 0 {
				return objectstore.Manifest{}, errors.New("Tier 2 manifest is not a regular file")
			}
			seenManifest = true
			continue
		}
		_, ok := expectedComponents[entry.Name()]
		if !ok || !entry.IsDir() || entry.Mode()&os.ModeSymlink != 0 {
			return objectstore.Manifest{}, errors.New("Tier 2 object has an unexpected component directory")
		}
		names = append(names, entry.Name())
	}
	if !seenManifest {
		return objectstore.Manifest{}, errors.New("Tier 2 object manifest is missing")
	}
	results := make(chan componentResult, len(names))
	for _, name := range names {
		go func() {
			children, err := remote.ReadDir(path.Join(root, name))
			results <- componentResult{name: name, children: children, err: err}
		}()
	}
	// Wait for all requests before the caller can close the SFTP session.
	var inspectionErr error
	for range names {
		result := <-results
		if result.err != nil {
			inspectionErr = errors.Join(inspectionErr, result.err)
			continue
		}
		members := expectedComponents[result.name]
		children := result.children
		if len(children) != len(members) {
			inspectionErr = errors.Join(inspectionErr, errors.New("Tier 2 component has unexpected members"))
			continue
		}
		valid := true
		for _, child := range children {
			if !members[child.Name()] || !child.Mode().IsRegular() || child.Mode()&os.ModeSymlink != 0 {
				valid = false
				break
			}
			delete(members, child.Name())
		}
		if valid && len(members) == 0 {
			delete(expectedComponents, result.name)
		}
	}
	if inspectionErr != nil || len(expectedComponents) != 0 {
		return objectstore.Manifest{}, errors.Join(inspectionErr, errors.New("Tier 2 object has missing or unexpected members"))
	}
	return manifest, nil
}

func verifyRemote(ctx context.Context, remote remoteFS, root string, key index.Key) (objectstore.Manifest, error) {
	manifest, err := inspectRemote(ctx, remote, root, key)
	if err != nil {
		return objectstore.Manifest{}, err
	}
	err = forEachFile(ctx, manifest.Files, func(ctx context.Context, expected objectstore.File) error {
		filename := path.Join(root, expected.Component, expected.Filename)
		if err := verifyRemoteFile(ctx, remote, filename, expected); err != nil {
			return fmt.Errorf("verify %s/%s: %w", expected.Component, expected.Filename, err)
		}
		return nil
	})
	if err != nil {
		return objectstore.Manifest{}, err
	}
	return manifest, nil
}

// Limit parallel files as well as SFTP requests per file.
func forEachFile(ctx context.Context, files []objectstore.File, visit func(context.Context, objectstore.File) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	jobs := make(chan objectstore.File)
	var workers sync.WaitGroup
	var once sync.Once
	var firstErr error
	for range min(len(files), 4) {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for file := range jobs {
				if ctx.Err() != nil {
					return
				}
				if err := visit(ctx, file); err != nil {
					once.Do(func() { firstErr = err; cancel() })
					return
				}
			}
		}()
	}
send:
	for _, file := range files {
		select {
		case jobs <- file:
		case <-ctx.Done():
			break send
		}
	}
	close(jobs)
	workers.Wait()
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}

type removalInspection struct {
	manifest objectstore.Manifest
	exists   bool
	empty    bool
	missing  bool
}

func inspectRemoteForRemoval(ctx context.Context, remote remoteFS, root string, key index.Key, expected string) (removalInspection, error) {
	info, err := remote.Lstat(root)
	if errors.Is(err, os.ErrNotExist) {
		return removalInspection{}, nil
	}
	if err != nil {
		return removalInspection{}, err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return removalInspection{}, errors.New("Tier 2 region object is not a real directory")
	}
	entries, err := remote.ReadDir(root)
	if err != nil {
		return removalInspection{}, err
	}
	if len(entries) == 0 {
		return removalInspection{exists: true, empty: true}, nil
	}
	manifest, err := readRemoteManifest(remote, root, key)
	if err != nil {
		return removalInspection{}, err
	}
	if manifest.BundleSHA256 != strings.ToLower(expected) {
		return removalInspection{}, errors.New("Tier 2 bundle hash does not match the trusted index")
	}

	expectedComponents := make(map[string]map[string]objectstore.File)
	for _, file := range manifest.Files {
		if expectedComponents[file.Component] == nil {
			expectedComponents[file.Component] = make(map[string]objectstore.File)
		}
		expectedComponents[file.Component][file.Filename] = file
	}
	seenComponents := make(map[string]bool, len(expectedComponents))
	seenManifest := false
	inspection := removalInspection{manifest: manifest, exists: true}
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return removalInspection{}, err
		}
		if entry.Name() == "manifest.json" {
			if !entry.Mode().IsRegular() || entry.Mode()&os.ModeSymlink != 0 {
				return removalInspection{}, errors.New("Tier 2 manifest is not a regular file")
			}
			seenManifest = true
			continue
		}
		members, ok := expectedComponents[entry.Name()]
		if !ok || !entry.IsDir() || entry.Mode()&os.ModeSymlink != 0 {
			return removalInspection{}, errors.New("Tier 2 object has an unexpected component directory")
		}
		seenComponents[entry.Name()] = true
		children, err := remote.ReadDir(path.Join(root, entry.Name()))
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				inspection.missing = true
				continue
			}
			return removalInspection{}, err
		}
		seenMembers := make(map[string]bool, len(children))
		for _, child := range children {
			file, ok := members[child.Name()]
			if !ok || !child.Mode().IsRegular() || child.Mode()&os.ModeSymlink != 0 || child.Size() != file.RawBytes {
				return removalInspection{}, errors.New("Tier 2 component contains an unexpected or changed file")
			}
			if err := verifyRemoteFile(ctx, remote, path.Join(root, entry.Name(), child.Name()), file); err != nil {
				return removalInspection{}, fmt.Errorf("verify %s/%s before cleanup: %w", entry.Name(), child.Name(), err)
			}
			seenMembers[child.Name()] = true
		}
		if len(seenMembers) != len(members) {
			inspection.missing = true
		}
	}
	if !seenManifest {
		return removalInspection{}, errors.New("Tier 2 object manifest is missing")
	}
	for component := range expectedComponents {
		if !seenComponents[component] {
			inspection.missing = true
		}
	}
	return inspection, nil
}

func verifyRemoteFile(ctx context.Context, remote remoteFS, filename string, expected objectstore.File) error {
	info, err := remote.Lstat(filename)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Size() != expected.RawBytes {
		return errors.New("Tier 2 member is not the expected regular file")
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
	if !opened.Mode().IsRegular() || opened.Size() != expected.RawBytes {
		_ = file.Close()
		return errors.New("opened Tier 2 member changed type or size")
	}
	copyErr := copyAndHashFromRemote(ctx, io.Discard, file, expected.RawBytes, expected.SHA256)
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

// SFTP files implement WriterTo with bounded, concurrent read requests.
// Keep hashing and cancellation in the write path when using that fast path.
func copyAndHashFromRemote(ctx context.Context, destination io.Writer, source io.Reader, size int64, expectedHash string) error {
	stream, ok := source.(io.WriterTo)
	if !ok {
		return copyAndHash(ctx, destination, source, size, expectedHash)
	}
	if size < 0 {
		return errors.New("invalid file size")
	}
	hash := sha256.New()
	writer := &boundedHashWriter{ctx: ctx, writer: io.MultiWriter(destination, hash), remaining: size}
	if _, err := stream.WriteTo(writer); err != nil {
		return err
	}
	if writer.remaining != 0 || hex.EncodeToString(hash.Sum(nil)) != strings.ToLower(expectedHash) {
		return errors.New("file size or SHA-256 does not match the manifest")
	}
	return ctx.Err()
}

type boundedHashWriter struct {
	ctx       context.Context
	writer    io.Writer
	remaining int64
}

func (w *boundedHashWriter) Write(data []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	if int64(len(data)) > w.remaining {
		return 0, errors.New("file is larger than its manifest size")
	}
	n, err := w.writer.Write(data)
	w.remaining -= int64(n)
	if err == nil && n != len(data) {
		err = io.ErrShortWrite
	}
	return n, err
}

func downloadMembers(ctx context.Context, remote remoteFS, root, destination string, files []objectstore.File) error {
	for _, file := range files {
		if err := os.Mkdir(pathJoinLocal(destination, file.Component), 0700); err != nil && !errors.Is(err, os.ErrExist) {
			return err
		}
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	jobs := make(chan objectstore.File)
	var workers sync.WaitGroup
	var once sync.Once
	var firstErr error
	for range min(len(files), 4) {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for file := range jobs {
				if ctx.Err() != nil {
					return
				}
				source, err := remote.Open(path.Join(root, file.Component, file.Filename))
				if err == nil {
					err = downloadFile(ctx, source, pathJoinLocal(destination, file.Component, file.Filename), file)
					err = errors.Join(err, source.Close())
				}
				if err != nil {
					once.Do(func() {
						firstErr = fmt.Errorf("recall %s/%s: %w", file.Component, file.Filename, err)
						cancel()
					})
					return
				}
			}
		}()
	}
send:
	for _, file := range files {
		select {
		case jobs <- file:
		case <-ctx.Done():
			break send
		}
	}
	close(jobs)
	workers.Wait()
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}

func downloadFile(ctx context.Context, source remoteFile, destination string, expected objectstore.File) error {
	before, err := source.Stat()
	if err != nil || !before.Mode().IsRegular() || before.Size() != expected.RawBytes {
		return errors.New("opened Tier 2 member is not the expected regular file")
	}
	output, err := os.OpenFile(destination, os.O_WRONLY|os.O_CREATE|os.O_EXCL, os.FileMode(expected.Mode&0777))
	if err != nil {
		return err
	}
	copyErr := copyAndHashFromRemote(ctx, output, source, expected.RawBytes, expected.SHA256)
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
	if before.Size() != after.Size() || !before.ModTime().Equal(after.ModTime()) {
		return errors.New("Tier 2 member changed during recall")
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
