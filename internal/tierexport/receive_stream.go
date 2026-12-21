//go:build linux

package tierexport

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// ReceiveStream retains a verified archive on an independent filesystem.
// The output is never replaced, and incomplete files are not published.
func ReceiveStream(ctx context.Context, input io.Reader, final string, reserve, limit uint64) (digest string, err error) {
	if input == nil || !filepath.IsAbs(final) || filepath.Clean(final) != final || final == "/" || reserve == 0 || limit == 0 {
		return "", errors.New("an input, new absolute output path, disk reserve and size limit are required")
	}
	parent := filepath.Dir(final)
	if err := privateDirectory(parent); err != nil {
		return "", err
	}
	if _, err := os.Lstat(final); !errors.Is(err, os.ErrNotExist) {
		return "", errors.New("backup output already exists or cannot be inspected")
	}
	file, err := os.CreateTemp(parent, ".tier-receive-")
	if err != nil {
		return "", err
	}
	partial := file.Name()
	defer func() {
		err = errors.Join(err, file.Close())
		if partial != "" {
			err = errors.Join(err, os.Remove(partial))
		}
	}()
	writtenHash := sha256.New()
	writer := &boundedReceiver{file: file, hash: writtenHash, reserve: reserve, limit: limit}
	if _, err := io.CopyBuffer(writer, &contextReader{ctx, input}, make([]byte, 128<<10)); err != nil {
		return "", err
	}
	if err := file.Sync(); err != nil {
		return "", err
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return "", err
	}
	readHash := sha256.New()
	if err := VerifyStream(ctx, io.TeeReader(file, readHash)); err != nil {
		return "", err
	}
	digest = hex.EncodeToString(writtenHash.Sum(nil))
	if digest != hex.EncodeToString(readHash.Sum(nil)) {
		return "", errors.New("stored backup differs from the received stream")
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := unix.Renameat2(unix.AT_FDCWD, partial, unix.AT_FDCWD, final, unix.RENAME_NOREPLACE); err != nil {
		return "", err
	}
	partial = ""
	if err := syncDir(parent); err != nil {
		return "", err
	}
	return digest, nil
}

type boundedReceiver struct {
	file    *os.File
	hash    io.Writer
	reserve uint64
	limit   uint64
	written uint64
	checked uint64
}

func (w *boundedReceiver) Write(p []byte) (int, error) {
	if uint64(len(p)) > w.limit-w.written {
		return 0, errors.New("backup exceeds the size limit")
	}
	// Check periodically and leave room for the next batch of writes.
	if w.written == 0 || w.written-w.checked >= 8<<20 {
		if err := requireFileSpace(w.file.Name(), w.reserve, 8<<20+int64(len(p))); err != nil {
			return 0, err
		}
		w.checked = w.written
	}
	n, err := io.MultiWriter(w.file, w.hash).Write(p)
	w.written += uint64(n)
	return n, err
}
