package tier3archive

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/localspace"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
)

const manifestName = "_fiesta/manifest.json"
const maxManifestBytes = 2 << 20

type Archive struct {
	Path           string
	Manifest       objectstore.Manifest
	CompressedSize int64
	CompressedHash string
}

// Pack creates a Tier 3 payload without contacting or authenticating to a
// remote service. The returned file is caller-owned and must be removed.
func Pack(ctx context.Context, dimensionRoot, tempRoot, zstdBinary string, key index.Key) (Archive, error) {
	if err := validateInputs(dimensionRoot, tempRoot, zstdBinary, key); err != nil {
		return Archive{}, err
	}
	files, err := bundle.ScanRegion(ctx, dimensionRoot, key)
	if err != nil {
		return Archive{}, err
	}
	manifest, err := newManifest(key, files)
	if err != nil {
		return Archive{}, err
	}
	if err := requireDir(tempRoot); err != nil {
		return Archive{}, err
	}
	free, err := availableBytes(tempRoot)
	if err != nil {
		return Archive{}, err
	}
	if uint64(manifest.RawBytes) > ^uint64(0)-(64<<20) || free < uint64(manifest.RawBytes)+(64<<20) {
		return Archive{}, errors.New("temporary disk reserve blocks Tier 3 archive creation")
	}
	archiveFile, err := os.CreateTemp(tempRoot, ".fiesta-tier3-*.tar.zst")
	if err != nil {
		return Archive{}, err
	}
	archivePath := archiveFile.Name()
	keep := false
	defer func() {
		_ = archiveFile.Close()
		if !keep {
			_ = os.Remove(archivePath)
		}
	}()
	if err := archiveFile.Chmod(0600); err != nil {
		return Archive{}, err
	}
	cmd := exec.CommandContext(ctx, zstdBinary, "-19", "-T1", "-q", "-c")
	pipeReader, pipeWriter := io.Pipe()
	cmd.Stdin = pipeReader
	cmd.Stdout = archiveFile
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		_ = pipeReader.Close()
		_ = pipeWriter.Close()
		return Archive{}, err
	}
	writeResult := make(chan error, 1)
	go func() {
		err := writeTar(ctx, pipeWriter, dimensionRoot, key, manifest)
		_ = pipeWriter.CloseWithError(err)
		writeResult <- err
	}()
	compressErr := cmd.Wait()
	_ = pipeReader.Close()
	writeErr := <-writeResult
	if writeErr != nil {
		return Archive{}, writeErr
	}
	if compressErr != nil {
		return Archive{}, fmt.Errorf("zstd compression failed: %w: %s", compressErr, strings.TrimSpace(stderr.String()))
	}
	if err := archiveFile.Sync(); err != nil {
		return Archive{}, err
	}
	if err := archiveFile.Close(); err != nil {
		return Archive{}, err
	}
	if err := exec.CommandContext(ctx, zstdBinary, "-t", "-q", archivePath).Run(); err != nil {
		return Archive{}, fmt.Errorf("zstd archive verification failed: %w", err)
	}
	current, err := bundle.ScanRegion(ctx, dimensionRoot, key)
	if err != nil {
		return Archive{}, err
	}
	currentManifest, err := newManifest(key, current)
	if err != nil || currentManifest.BundleSHA256 != manifest.BundleSHA256 {
		return Archive{}, errors.New("source bundle changed while Tier 3 archive was created")
	}
	info, err := os.Stat(archivePath)
	if err != nil {
		return Archive{}, err
	}
	hash, err := fileSHA256(archivePath)
	if err != nil {
		return Archive{}, err
	}
	keep = true
	return Archive{Path: archivePath, Manifest: manifest, CompressedSize: info.Size(), CompressedHash: hash}, nil
}

// Unpack validates the compressed-object hash, archive manifest, and every
// region member before returning a prepared bundle for a caller to install.
func Unpack(ctx context.Context, archivePath, stagingRoot, zstdBinary string, key index.Key, expectedArchiveHash, expectedBundleHash string, ledger *localspace.Ledger) (result objectstore.Prepared, err error) {
	if !filepath.IsAbs(archivePath) || !filepath.IsAbs(stagingRoot) || zstdBinary == "" || !validKey(key) || !validHash(expectedArchiveHash) || !validHash(expectedBundleHash) {
		return objectstore.Prepared{}, errors.New("absolute paths, a valid region key, and trusted archive and bundle hashes are required")
	}
	archiveInfo, err := os.Lstat(archivePath)
	if err != nil {
		return objectstore.Prepared{}, err
	}
	if !archiveInfo.Mode().IsRegular() || archiveInfo.Mode()&os.ModeSymlink != 0 {
		return objectstore.Prepared{}, errors.New("Tier 3 archive must be a regular file")
	}
	archiveHash, err := fileSHA256(archivePath)
	if err != nil {
		return objectstore.Prepared{}, err
	}
	if archiveHash != strings.ToLower(expectedArchiveHash) {
		return objectstore.Prepared{}, errors.New("Tier 3 archive hash does not match the trusted index")
	}
	if err := ensureDir(stagingRoot); err != nil {
		return objectstore.Prepared{}, err
	}
	same, err := sameDevice(filepath.Dir(archivePath), stagingRoot)
	if err != nil {
		return objectstore.Prepared{}, err
	}
	if !same {
		return objectstore.Prepared{}, errors.New("Tier 3 archive and restore staging must share a filesystem for reserve accounting")
	}
	if ledger == nil {
		return objectstore.Prepared{}, errors.New("local disk reserve ledger is required")
	}
	var prepared objectstore.Prepared
	complete := false
	defer func() {
		if !complete && prepared.Path != "" {
			err = errors.Join(err, prepared.Cleanup())
		}
	}()
	cmd := exec.CommandContext(ctx, zstdBinary, "-d", "-q", "-c", archivePath)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return objectstore.Prepared{}, err
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		return objectstore.Prepared{}, err
	}
	readErr := readTar(ctx, stdout, stagingRoot, key, expectedBundleHash, ledger, &prepared)
	if readErr != nil {
		_ = stdout.Close()
	}
	decompressErr := cmd.Wait()
	if readErr != nil {
		return objectstore.Prepared{}, readErr
	}
	if decompressErr != nil {
		return objectstore.Prepared{}, fmt.Errorf("zstd decompression failed: %w: %s", decompressErr, strings.TrimSpace(stderr.String()))
	}
	complete = true
	return prepared, nil
}

func writeTar(ctx context.Context, output io.Writer, dimensionRoot string, key index.Key, manifest objectstore.Manifest) error {
	writer := tar.NewWriter(output)
	data, err := json.Marshal(manifest)
	if err != nil {
		return err
	}
	if err := writer.WriteHeader(&tar.Header{Name: manifestName, Mode: 0600, Size: int64(len(data)), Typeflag: tar.TypeReg, ModTime: time.Unix(0, 0).UTC(), Format: tar.FormatUSTAR}); err != nil {
		return err
	}
	if _, err := writer.Write(data); err != nil {
		return err
	}
	for _, item := range manifest.Files {
		if err := ctx.Err(); err != nil {
			return err
		}
		name := item.Component + "/" + item.Filename
		if err := writer.WriteHeader(&tar.Header{Name: name, Mode: int64(item.Mode), Size: item.RawBytes, Typeflag: tar.TypeReg, ModTime: item.ModTime.UTC(), Format: tar.FormatUSTAR}); err != nil {
			return err
		}
		path := filepath.Join(dimensionRoot, item.Component, item.Filename)
		fd, err := syscall.Open(path, syscall.O_RDONLY|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0)
		if err != nil {
			return err
		}
		file := os.NewFile(uintptr(fd), path)
		var before syscall.Stat_t
		if err := syscall.Fstat(fd, &before); err != nil {
			_ = file.Close()
			return err
		}
		if before.Mode&syscall.S_IFMT != syscall.S_IFREG || before.Size != item.RawBytes {
			_ = file.Close()
			return errors.New("region bundle member changed before archive read")
		}
		hasher := sha256.New()
		written, copyErr := io.CopyN(io.MultiWriter(writer, hasher), file, item.RawBytes)
		var after syscall.Stat_t
		statErr := syscall.Fstat(fd, &after)
		closeErr := file.Close()
		if copyErr != nil || written != item.RawBytes {
			return errors.Join(copyErr, io.ErrUnexpectedEOF)
		}
		if statErr != nil {
			return statErr
		}
		if closeErr != nil {
			return closeErr
		}
		if before.Dev != after.Dev || before.Ino != after.Ino || before.Size != after.Size || before.Mtim != after.Mtim || before.Ctim != after.Ctim || hex.EncodeToString(hasher.Sum(nil)) != item.SHA256 {
			return errors.New("region bundle member changed during archive read")
		}
	}
	return writer.Close()
}

func readTar(ctx context.Context, input io.Reader, stagingRoot string, key index.Key, expectedBundleHash string, ledger *localspace.Ledger, prepared *objectstore.Prepared) error {
	reader := tar.NewReader(input)
	header, err := reader.Next()
	if err != nil {
		return errors.New("Tier 3 archive has no manifest")
	}
	if header.Name != manifestName || header.Typeflag != tar.TypeReg || header.Size < 1 || header.Size > maxManifestBytes {
		return errors.New("Tier 3 archive manifest entry is invalid")
	}
	data, err := io.ReadAll(io.LimitReader(reader, maxManifestBytes+1))
	if err != nil || int64(len(data)) != header.Size {
		return errors.New("Tier 3 archive manifest is truncated")
	}
	var manifest objectstore.Manifest
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&manifest); err != nil {
		return fmt.Errorf("decode Tier 3 archive manifest: %w", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return errors.New("Tier 3 archive manifest has trailing data")
	}
	if err := validateManifest(manifest, key); err != nil {
		return err
	}
	if manifest.BundleSHA256 != strings.ToLower(expectedBundleHash) {
		return errors.New("Tier 3 region manifest does not match the trusted bundle hash")
	}
	size, err := localspace.StageSize(manifest.RawBytes, len(manifest.Files))
	if err != nil {
		return err
	}
	stage, err := ledger.NewStage(ctx, stagingRoot, size, localspace.Reference{
		Source: "tier3", Dimension: key.Dimension, RegionX: key.RegionX, RegionZ: key.RegionZ,
		BundleSHA256: manifest.BundleSHA256,
	})
	if err != nil {
		return err
	}
	*prepared = objectstore.NewPrepared(stage, manifest)

	for _, item := range manifest.Files {
		if err := ctx.Err(); err != nil {
			return err
		}
		header, err := reader.Next()
		if err != nil {
			return errors.New("Tier 3 archive is missing a region member")
		}
		if header.Name != item.Component+"/"+item.Filename || header.Typeflag != tar.TypeReg || header.Size != item.RawBytes || header.Size < 0 {
			return errors.New("Tier 3 archive member does not match its manifest")
		}
		componentDir := filepath.Join(prepared.Path, item.Component)
		if err := os.Mkdir(componentDir, 0700); err != nil && !errors.Is(err, os.ErrExist) {
			return err
		}
		target := filepath.Join(componentDir, item.Filename)
		file, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, 0600)
		if err != nil {
			return err
		}
		hasher := sha256.New()
		written, copyErr := io.CopyN(io.MultiWriter(file, hasher), reader, item.RawBytes)
		syncErr := file.Sync()
		closeErr := file.Close()
		if copyErr != nil || written != item.RawBytes {
			return errors.Join(copyErr, io.ErrUnexpectedEOF)
		}
		if syncErr != nil {
			return syncErr
		}
		if closeErr != nil {
			return closeErr
		}
		if hex.EncodeToString(hasher.Sum(nil)) != item.SHA256 {
			return errors.New("Tier 3 archive member hash is invalid")
		}
	}
	if _, err := reader.Next(); !errors.Is(err, io.EOF) {
		return errors.New("Tier 3 archive contains unexpected trailing entries")
	}
	files, err := bundle.ScanRegion(ctx, prepared.Path, key)
	if err != nil {
		return err
	}
	if len(files) != len(manifest.Files) {
		return errors.New("restored region bundle failed validation")
	}
	actual := make(map[string]index.BundleFile, len(files))
	for _, file := range files {
		actual[file.Component+"\x00"+file.Filename] = file
	}
	verifiedFiles := make([]index.BundleFile, 0, len(manifest.Files))
	for _, item := range manifest.Files {
		file, ok := actual[item.Component+"\x00"+item.Filename]
		if !ok || file.RawBytes != item.RawBytes || file.SHA256 != item.SHA256 {
			return errors.New("restored region member failed manifest validation")
		}
		file.Mode = item.Mode
		file.ModTime = item.ModTime
		verifiedFiles = append(verifiedFiles, file)
	}
	if index.BundleManifestHash(verifiedFiles) != manifest.BundleSHA256 {
		return errors.New("restored region bundle failed validation")
	}
	for _, item := range manifest.Files {
		target := filepath.Join(prepared.Path, item.Component, item.Filename)
		if err := os.Chmod(target, os.FileMode(item.Mode)&0777); err != nil {
			return err
		}
		if err := os.Chtimes(target, item.ModTime, item.ModTime); err != nil {
			return err
		}
	}
	return nil
}

func newManifest(key index.Key, files []index.BundleFile) (objectstore.Manifest, error) {
	manifest := objectstore.Manifest{Version: 1, Dimension: key.Dimension, RegionX: key.RegionX, RegionZ: key.RegionZ}
	for _, file := range files {
		manifest.Files = append(manifest.Files, objectstore.File{Component: file.Component, Filename: file.Filename, RawBytes: file.RawBytes, SHA256: strings.ToLower(file.SHA256), Mode: file.Mode & 0777, ModTime: file.ModTime.UTC()})
		if file.RawBytes <= 0 || manifest.RawBytes > int64(^uint64(0)>>1)-file.RawBytes {
			return objectstore.Manifest{}, errors.New("region bundle size is invalid")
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

func ValidateManifest(manifest objectstore.Manifest, key index.Key) error {
	return validateManifest(manifest, key)
}

func validateManifest(manifest objectstore.Manifest, key index.Key) error {
	if manifest.Version != 1 || manifest.Dimension != key.Dimension || manifest.RegionX != key.RegionX || manifest.RegionZ != key.RegionZ || len(manifest.Files) == 0 || len(manifest.Files) > 4096 || !validHash(manifest.BundleSHA256) {
		return errors.New("Tier 3 archive manifest identity or member count is invalid")
	}
	var total int64
	terrain := false
	for i, file := range manifest.Files {
		if file.Component != "region" && file.Component != "entities" && file.Component != "poi" || file.RawBytes <= 0 || file.Mode > 0777 || !validHash(file.SHA256) || path.Base(file.Filename) != file.Filename || strings.ContainsAny(file.Filename, "/\\\x00") {
			return errors.New("Tier 3 archive manifest member is invalid")
		}
		if i > 0 {
			previous := manifest.Files[i-1]
			if previous.Component > file.Component || previous.Component == file.Component && previous.Filename >= file.Filename {
				return errors.New("Tier 3 archive manifest members are not uniquely ordered")
			}
		}
		belongs, err := bundle.IsRegionMember(file.Filename, key)
		if err != nil || !belongs {
			return errors.New("Tier 3 archive member belongs to another region")
		}
		if file.Component == "region" && file.Filename == fmt.Sprintf("r.%d.%d.mca", key.RegionX, key.RegionZ) {
			terrain = true
		}
		if total > int64(^uint64(0)>>1)-file.RawBytes {
			return errors.New("Tier 3 archive size overflows int64")
		}
		total += file.RawBytes
	}
	if !terrain || total != manifest.RawBytes || index.BundleManifestHash(toIndexFiles(manifest.Files)) != manifest.BundleSHA256 {
		return errors.New("Tier 3 archive manifest aggregate is inconsistent")
	}
	return nil
}

func toIndexFiles(files []objectstore.File) []index.BundleFile {
	result := make([]index.BundleFile, len(files))
	for i, file := range files {
		result[i] = index.BundleFile{Component: file.Component, Filename: file.Filename, RawBytes: file.RawBytes, SHA256: file.SHA256, Mode: file.Mode, ModTime: file.ModTime}
	}
	return result
}

func validateInputs(dimensionRoot, tempRoot, zstdBinary string, key index.Key) error {
	if !filepath.IsAbs(dimensionRoot) || !filepath.IsAbs(tempRoot) || zstdBinary == "" || !validKey(key) {
		return errors.New("absolute roots, a zstd executable, and a valid region key are required")
	}
	return nil
}

func validKey(key index.Key) bool {
	return key.Dimension == "overworld" || key.Dimension == "nether" || key.Dimension == "end"
}

func validHash(value string) bool {
	if len(value) != 64 {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}

func requireDir(dir string) error {
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return errors.New("directory must be a real directory")
	}
	return nil
}

func ensureDir(dir string) error {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	return requireDir(dir)
}

func availableBytes(root string) (uint64, error) {
	var stat syscall.Statfs_t
	if err := syscall.Statfs(root, &stat); err != nil {
		return 0, err
	}
	if stat.Bsize <= 0 || stat.Bavail < 0 || uint64(stat.Bavail) > ^uint64(0)/uint64(stat.Bsize) {
		return 0, errors.New("filesystem free-space measurement overflowed")
	}
	return stat.Bavail * uint64(stat.Bsize), nil
}

func sameDevice(first, second string) (bool, error) {
	var firstStat, secondStat syscall.Stat_t
	if err := syscall.Stat(first, &firstStat); err != nil {
		return false, err
	}
	if err := syscall.Stat(second, &secondStat); err != nil {
		return false, err
	}
	return firstStat.Dev == secondStat.Dev, nil
}

func fileSHA256(filePath string) (string, error) {
	fd, err := syscall.Open(filePath, syscall.O_RDONLY|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return "", err
	}
	file := os.NewFile(uintptr(fd), filePath)
	defer file.Close()
	var before, after syscall.Stat_t
	if err := syscall.Fstat(fd, &before); err != nil {
		return "", err
	}
	if before.Mode&syscall.S_IFMT != syscall.S_IFREG || before.Size <= 0 {
		return "", errors.New("archive must be a non-empty regular file")
	}
	hash := sha256.New()
	if _, err := io.Copy(hash, file); err != nil {
		return "", err
	}
	if err := syscall.Fstat(fd, &after); err != nil {
		return "", err
	}
	if before.Dev != after.Dev || before.Ino != after.Ino || before.Size != after.Size || before.Mtim != after.Mtim || before.Ctim != after.Ctim {
		return "", errors.New("archive changed while being hashed")
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}
