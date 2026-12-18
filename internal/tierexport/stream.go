//go:build linux

package tierexport

import (
	"archive/tar"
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
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/localspace"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
	"golang.org/x/sys/unix"
)

// Stream writes a snapshot as a PAX tar without materializing a second world.
// The caller must hold the offline writer barriers throughout. The archive is
// complete only when Stream returns nil and the consumer verifies its manifests.
func Stream(ctx context.Context, regions []index.Region, source Fetcher, ledger *localspace.Ledger,
	stage string, backing, visible map[string]string, output io.Writer) error {
	if output == nil || source == nil || ledger == nil {
		return errors.New("snapshot output, source and staging ledger are required")
	}
	if err := privateDirectory(stage); err != nil {
		return err
	}
	if err := validateLocal(ctx, backing, visible, stage); err != nil {
		return err
	}
	w := tar.NewWriter(output)
	remote := Manifest{Version: 1, Records: []Record{}}
	local := LocalManifest{Version: 1, Files: []LocalFile{}}
	seen := make(map[string]bool)
	add := func(name string) error {
		if !filepath.IsLocal(name) || filepath.Clean(name) != name || strings.Contains(name, "\\") || seen[name] {
			return errors.New("unsafe or duplicate snapshot path")
		}
		seen[name] = true
		return nil
	}
	for _, region := range regions {
		if err := ctx.Err(); err != nil {
			return err
		}
		prepared, err := source.Fetch(ctx, region.Key, stage, region.SHA256, ledger)
		if err != nil {
			return fmt.Errorf("fetch snapshot region: %w", err)
		}
		copyErr := func() error {
			if err := checkPrepared(region, prepared.Manifest); err != nil {
				return err
			}
			for _, f := range prepared.Manifest.Files {
				name := filepath.Join(region.Dimension, dimensionDirectory(region.Dimension), f.Component, f.Filename)
				if err := add(name); err != nil {
					return err
				}
				expected := f
				if _, err := streamFile(ctx, w, name, filepath.Join(prepared.Path, f.Component, f.Filename), &expected); err != nil {
					return err
				}
			}
			return nil
		}()
		if err := errors.Join(copyErr, prepared.Cleanup()); err != nil {
			return err
		}
		remote.Records = append(remote.Records, Record{region.Dimension, region.RegionX, region.RegionZ, region.SHA256, prepared.Manifest.Files})
	}
	err := walkLocal(ctx, backing, visible, func(dim, rel, source string, entry os.DirEntry) error {
		name := filepath.Join(dim, rel)
		if err := add(name); err != nil {
			return err
		}
		if entry.IsDir() {
			return w.WriteHeader(&tar.Header{Name: filepath.ToSlash(name) + "/", Typeflag: tar.TypeDir, Mode: 0700, Format: tar.FormatPAX})
		}
		file, err := streamFile(ctx, w, name, source, nil)
		if err != nil {
			return err
		}
		file.Dimension, file.Path = dim, filepath.ToSlash(rel)
		local.Files = append(local.Files, file)
		return nil
	})
	if err != nil {
		return err
	}
	sort.Slice(remote.Records, func(i, j int) bool {
		a, b := remote.Records[i], remote.Records[j]
		if a.Dimension != b.Dimension {
			return a.Dimension < b.Dimension
		}
		if a.RegionX != b.RegionX {
			return a.RegionX < b.RegionX
		}
		return a.RegionZ < b.RegionZ
	})
	sort.Slice(local.Files, func(i, j int) bool {
		a, b := local.Files[i], local.Files[j]
		if a.Dimension != b.Dimension {
			return a.Dimension < b.Dimension
		}
		return a.Path < b.Path
	})
	for _, manifest := range []struct {
		name string
		data any
	}{{"manifest.json", remote}, {"local-manifest.json", local}} {
		data, err := json.MarshalIndent(manifest.data, "", "  ")
		if err != nil {
			return err
		}
		data = append(data, '\n')
		if err := w.WriteHeader(&tar.Header{Name: manifest.name, Mode: 0600, Size: int64(len(data)), Typeflag: tar.TypeReg, Format: tar.FormatPAX}); err != nil {
			return err
		}
		if _, err := w.Write(data); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return w.Close()
}

func streamFile(ctx context.Context, w *tar.Writer, name, source string, expected *objectstore.File) (LocalFile, error) {
	var record LocalFile
	fd, err := unix.Open(source, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return record, err
	}
	in := os.NewFile(uintptr(fd), source)
	defer in.Close()
	var before, after, named unix.Stat_t
	if err := unix.Fstat(fd, &before); err != nil || before.Mode&unix.S_IFMT != unix.S_IFREG || before.Size < 0 || before.Nlink != 1 {
		return record, errors.New("snapshot source is not a single-link regular file")
	}
	mode := uint32(before.Mode & 0777)
	modified := time.Unix(before.Mtim.Sec, before.Mtim.Nsec).UTC()
	if expected != nil {
		if before.Size != expected.RawBytes {
			return record, errors.New("staged region size differs from its manifest")
		}
		mode = expected.Mode & 0777
		modified = expected.ModTime
	}
	if err := w.WriteHeader(&tar.Header{Name: filepath.ToSlash(name), Mode: int64(mode), Size: before.Size,
		ModTime: modified, Typeflag: tar.TypeReg, Format: tar.FormatPAX}); err != nil {
		return record, err
	}
	hash := sha256.New()
	buf := make([]byte, 128<<10)
	var count int64
	for {
		if err := ctx.Err(); err != nil {
			return record, err
		}
		n, readErr := in.Read(buf)
		if n > 0 {
			count += int64(n)
			if count > before.Size {
				return record, errors.New("snapshot source grew during streaming")
			}
			if _, err := io.MultiWriter(w, hash).Write(buf[:n]); err != nil {
				return record, err
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return record, readErr
		}
	}
	if err := unix.Fstat(fd, &after); err != nil {
		return record, err
	}
	if err := unix.Lstat(source, &named); err != nil {
		return record, err
	}
	if count != before.Size || before.Dev != after.Dev || before.Ino != after.Ino || before.Size != after.Size ||
		before.Mtim != after.Mtim || before.Ctim != after.Ctim || after.Dev != named.Dev || after.Ino != named.Ino {
		return record, errors.New("snapshot source changed during streaming")
	}
	digest := hex.EncodeToString(hash.Sum(nil))
	if expected != nil && digest != expected.SHA256 {
		return record, errors.New("staged region checksum differs from its manifest")
	}
	return LocalFile{Bytes: count, SHA256: digest, Mode: mode, ModTime: modified}, nil
}
