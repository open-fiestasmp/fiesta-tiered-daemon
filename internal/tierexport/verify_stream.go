//go:build linux

package tierexport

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
	"math"
	"os"
	"path"
	"path/filepath"
	"strings"
)

// VerifyStream checks a streamed snapshot against its manifests without
// extracting it. The caller must also check the producer's exit status.
func VerifyStream(ctx context.Context, input io.Reader) error {
	return readStream(ctx, input, "", 0, 0, nil)
}

func readStream(ctx context.Context, input io.Reader, output string, reserve, limit uint64, consume func(context.Context, io.Reader, *tar.Header) (string, error)) error {
	if input == nil {
		return errors.New("snapshot input is required")
	}
	tracked := &tarTail{Reader: input}
	reader := tar.NewReader(tracked)
	actual := make(map[string]expectedFile)
	var remote Manifest
	var local LocalManifest
	manifests := make(map[string]bool)
	directories := make(map[string]bool)
	var lastSize int64
	var written uint64
	var entries int
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		before := tracked.count
		header, err := reader.Next()
		if err == io.EOF {
			padding := (512 - lastSize%512) % 512
			if tracked.count-before != padding+1024 {
				return errors.New("snapshot tar is missing its terminator")
			}
			break
		}
		if err != nil {
			return err
		}
		entries++
		if entries > 2_000_000 {
			return errors.New("snapshot has too many entries")
		}
		lastSize = header.Size
		name := strings.TrimSuffix(header.Name, "/")
		dim, _, _ := strings.Cut(name, "/")
		if !path.IsAbs(name) && path.Clean(name) == name && !strings.Contains(name, "\\") &&
			(dim == "overworld" || dim == "nether" || dim == "end") && header.Typeflag == tar.TypeDir {
			if directories[name] || header.Size != 0 || header.Mode != 0700 {
				return errors.New("invalid snapshot directory")
			}
			if _, exists := actual[name]; exists {
				return errors.New("snapshot directory conflicts with a file")
			}
			directories[name] = true
			if output != "" {
				if err := requireFileSpace(output, reserve, 32768); err != nil {
					return err
				}
				if err := os.MkdirAll(filepath.Join(output, name), 0700); err != nil {
					return err
				}
			}
			continue
		}
		if header.Typeflag != tar.TypeReg || header.Name != name || path.IsAbs(name) || path.Clean(name) != name || strings.Contains(name, "\\") {
			return errors.New("invalid snapshot tar entry")
		}
		if header.Size < 0 || uint64(header.Size) > math.MaxUint64-written ||
			(limit != 0 && (written > limit || uint64(header.Size) > limit-written)) {
			return errors.New("snapshot exceeds the restore size limit")
		}
		written += uint64(header.Size)
		if name == "manifest.json" || name == "local-manifest.json" {
			if manifests[name] || header.Size <= 0 || header.Size > 128<<20 || header.Mode != 0600 {
				return errors.New("invalid snapshot manifest entry")
			}
			manifests[name] = true
			data, err := io.ReadAll(reader)
			if err != nil {
				return err
			}
			decoder := json.NewDecoder(bytes.NewReader(data))
			decoder.DisallowUnknownFields()
			var target any = &remote
			if name == "local-manifest.json" {
				target = &local
			}
			if err := decoder.Decode(target); err != nil {
				return err
			}
			if err := decoder.Decode(&struct{}{}); err != io.EOF {
				return errors.New("snapshot manifest has trailing data")
			}
			if output != "" {
				if _, err := restoreFile(ctx, bytes.NewReader(data), output, name, header, reserve); err != nil {
					return err
				}
			}
			continue
		}
		if !strings.Contains(name, "/") || (dim != "overworld" && dim != "nether" && dim != "end") || header.Mode&^0777 != 0 {
			return errors.New("invalid snapshot file path or mode")
		}
		if _, exists := actual[name]; exists || directories[name] {
			return errors.New("duplicate snapshot file")
		}
		var digest string
		if consume != nil {
			digest, err = consume(ctx, reader, header)
		} else if output != "" {
			digest, err = restoreFile(ctx, reader, output, name, header, reserve)
		} else {
			hash := sha256.New()
			_, err = io.Copy(hash, &contextReader{ctx, reader})
			digest = hex.EncodeToString(hash.Sum(nil))
		}
		if err != nil {
			return err
		}
		actual[name] = expectedFile{header.Size, digest, uint32(header.Mode), header.ModTime}
	}
	// The Go tar reader also accepts EOF without the two terminating blocks.
	if !tracked.ended() {
		return errors.New("snapshot tar is missing its terminator")
	}
	var extra [1]byte
	if n, err := tracked.Read(extra[:]); n != 0 || err != io.EOF {
		return errors.New("snapshot tar has trailing data or a read error")
	}
	if len(manifests) != 2 {
		return errors.New("snapshot manifests are missing")
	}
	expected, err := snapshotFiles(remote, local)
	if err != nil {
		return err
	}
	if len(expected) != len(actual) {
		return errors.New("snapshot file count differs from manifests")
	}
	for name, want := range expected {
		got, ok := actual[name]
		if !ok || got.size != want.size || got.hash != want.hash || got.mode != want.mode || !got.modified.Equal(want.modified) {
			return fmt.Errorf("snapshot file differs from manifest: %s", name)
		}
	}
	return nil
}

// restoreFile writes only into a new private staging tree. The caller checks
// the archive path and publishes the tree only after independent verification.
func restoreFile(ctx context.Context, input io.Reader, output, name string, header *tar.Header, reserve uint64) (digest string, err error) {
	dest := filepath.Join(output, filepath.FromSlash(name))
	if err := requireFileSpace(output, reserve, 32768); err != nil {
		return "", err
	}
	if err := requireFileSpace(output, reserve, header.Size); err != nil {
		return "", err
	}
	if err := os.MkdirAll(filepath.Dir(dest), 0700); err != nil {
		return "", err
	}
	file, err := os.OpenFile(dest, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return "", err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	hash := sha256.New()
	n, err := io.Copy(io.MultiWriter(file, hash), &contextReader{ctx, input})
	if err != nil || n != header.Size {
		return "", errors.Join(errors.New("snapshot file is incomplete"), err)
	}
	if err := file.Chmod(os.FileMode(header.Mode)); err != nil {
		return "", err
	}
	if name != "manifest.json" && name != "local-manifest.json" {
		if err := os.Chtimes(dest, header.ModTime, header.ModTime); err != nil {
			return "", err
		}
	}
	if err := file.Sync(); err != nil {
		return "", err
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

type contextReader struct {
	ctx context.Context
	io.Reader
}

func (r *contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.Reader.Read(p)
}

type tarTail struct {
	io.Reader
	tail  []byte
	count int64
}

func (r *tarTail) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	r.count += int64(n)
	if n >= 1024 {
		r.tail = append(r.tail[:0], p[n-1024:n]...)
	} else if n > 0 {
		if len(r.tail)+n > 1024 {
			r.tail = r.tail[len(r.tail)+n-1024:]
		}
		r.tail = append(r.tail, p[:n]...)
	}
	return n, err
}

func (r *tarTail) ended() bool {
	return len(r.tail) == 1024 && bytes.Equal(r.tail, make([]byte, 1024))
}
