//go:build linux

package tierexport

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"golang.org/x/sys/unix"
)

var gitSHA = regexp.MustCompile(`^[0-9a-f]{40}$`)

type DeltaFile struct {
	SHA     string `json:"sha"`
	Bytes   int64  `json:"bytes"`
	Changed bool   `json:"changed"`
}

// StageDeltaStream verifies an offline snapshot while retaining only files
// whose Git blob IDs differ from the supplied, pinned base tree. The output
// is published only after both snapshot manifests have been checked.
func StageDeltaStream(ctx context.Context, input io.Reader, final string, base map[string]string, reserve, limit uint64) (err error) {
	if input == nil || !filepath.IsAbs(final) || filepath.Clean(final) != final || final == "/" ||
		reserve == 0 || limit == 0 || len(base) == 0 {
		return errors.New("snapshot input, new output, base tree, disk reserve and delta limit are required")
	}
	for name, sha := range base {
		dim, _, ok := strings.Cut(name, "/")
		if !ok || (dim != "overworld" && dim != "nether" && dim != "end") ||
			path.Clean(name) != name || strings.Contains(name, "\\") || !gitSHA.MatchString(sha) {
			return errors.New("invalid base tree entry")
		}
	}
	parent := filepath.Dir(final)
	if err := privateDirectory(parent); err != nil {
		return err
	}
	if _, err := os.Lstat(final); !errors.Is(err, os.ErrNotExist) {
		return errors.New("delta output already exists or cannot be inspected")
	}
	if err := requireFileSpace(parent, reserve, 0); err != nil {
		return err
	}
	partial, err := os.MkdirTemp(parent, ".tier-delta-")
	if err != nil {
		return err
	}
	defer func() {
		if partial != "" {
			err = errors.Join(err, os.RemoveAll(partial))
		}
	}()
	files := make(map[string]DeltaFile)
	var staged uint64
	var buffer bytes.Buffer
	const maxBlob = 18_000_000
	consume := func(ctx context.Context, in io.Reader, h *tar.Header) (digest string, err error) {
		gitHash, contentHash := sha1.New(), sha256.New()
		fmt.Fprintf(gitHash, "blob %d\x00", h.Size)
		buffer.Reset()
		writers := []io.Writer{gitHash, contentHash}
		if h.Size <= maxBlob {
			writers = append(writers, &buffer)
		}
		n, err := io.Copy(io.MultiWriter(writers...), &contextReader{ctx, in})
		if err != nil || n != h.Size {
			return "", errors.Join(errors.New("snapshot file is incomplete"), err)
		}
		sha := hex.EncodeToString(gitHash.Sum(nil))
		changed := base[h.Name] != sha
		if changed {
			if h.Size > maxBlob || uint64(h.Size) > limit-staged {
				return "", errors.New("changed file exceeds the blob or delta limit")
			}
			if err := requireFileSpace(partial, reserve, h.Size); err != nil {
				return "", err
			}
			dest := filepath.Join(partial, "files", filepath.FromSlash(h.Name))
			if err := os.MkdirAll(filepath.Dir(dest), 0700); err != nil {
				return "", err
			}
			if err := writeFile(dest, buffer.Bytes(), 0600); err != nil {
				return "", err
			}
			if err := syncDir(filepath.Dir(dest)); err != nil {
				return "", err
			}
			staged += uint64(h.Size)
		}
		files[h.Name] = DeltaFile{SHA: sha, Bytes: h.Size, Changed: changed}
		return hex.EncodeToString(contentHash.Sum(nil)), nil
	}
	if err := readStream(ctx, input, "", 0, 0, consume); err != nil {
		return err
	}
	missing := []string{}
	for name := range base {
		if _, ok := files[name]; !ok {
			missing = append(missing, name)
		}
	}
	sort.Strings(missing)
	data, err := json.Marshal(struct {
		Version int                  `json:"version"`
		Files   map[string]DeltaFile `json:"files"`
		Missing []string             `json:"missing"`
	}{1, files, missing})
	if err != nil {
		return err
	}
	if err := requireFileSpace(partial, reserve, int64(len(data))); err != nil {
		return err
	}
	if err := writeFile(filepath.Join(partial, "delta.json"), append(data, '\n'), 0600); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := syncTreeDirs(partial); err != nil {
		return err
	}
	if err := unix.Renameat2(unix.AT_FDCWD, partial, unix.AT_FDCWD, final, unix.RENAME_NOREPLACE); err != nil {
		return err
	}
	partial = ""
	return syncDir(parent)
}
