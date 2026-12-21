//go:build linux

package tierexport

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
)

// RestoreStream verifies and extracts a snapshot into a new private directory.
// It never replaces an existing world. A failed restore removes its own stage.
func RestoreStream(ctx context.Context, input io.Reader, final string, reserve, limit uint64) (err error) {
	if !filepath.IsAbs(final) || filepath.Clean(final) != final || final == "/" || reserve == 0 || limit == 0 {
		return errors.New("a new absolute output path, disk reserve and size limit are required")
	}
	parent := filepath.Dir(final)
	if err := privateDirectory(parent); err != nil {
		return err
	}
	if _, err := os.Lstat(final); !errors.Is(err, os.ErrNotExist) {
		return errors.New("restore output already exists or cannot be inspected")
	}
	partial, err := os.MkdirTemp(parent, ".tier-restore-")
	if err != nil {
		return err
	}
	defer func() {
		if partial != "" {
			err = errors.Join(err, os.RemoveAll(partial))
		}
	}()
	if err := readStream(ctx, input, partial, reserve, limit, nil); err != nil {
		return err
	}
	if err := VerifySnapshot(ctx, partial); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := Publish(partial, final); err != nil {
		return err
	}
	partial = ""
	return nil
}
