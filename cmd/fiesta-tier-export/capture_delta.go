//go:build linux

package main

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/tierexport"
	"golang.org/x/sys/unix"
)

func captureDeltaSnapshot(ctx context.Context, configPath, scratch, output string, base map[string]string, reserve, limit uint64) (err error) {
	cfg, err := readConfig(configPath)
	if err != nil {
		return err
	}
	if !filepath.IsAbs(output) || filepath.Clean(output) != output || output == "/" {
		return errors.New("output must be a clean absolute path")
	}
	parent := filepath.Dir(output)
	if err := privateParent(parent); err != nil {
		return err
	}
	protected := append([]string{cfg.StateDirectory, cfg.ControlDirectory, cfg.StagingRoot, cfg.ChunkyLock}, values(cfg.Backing)...)
	protected = append(protected, values(cfg.Visible)...)
	for _, path := range protected {
		if !filepath.IsAbs(path) || filepath.Clean(path) != path || overlaps(parent, path) {
			return errors.New("output parent must be separate from runtime paths")
		}
	}
	if _, err := os.Lstat(output); !errors.Is(err, os.ErrNotExist) {
		return errors.New("delta output already exists or cannot be inspected")
	}
	stage, err := os.MkdirTemp(parent, ".tier-capture-")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(stage)) }()
	reader, writer := io.Pipe()
	done := make(chan error, 1)
	go func() {
		err := streamSnapshot(ctx, configPath, scratch, writer)
		writer.CloseWithError(err)
		done <- err
	}()
	stageErr := tierexport.StageDeltaStream(ctx, reader, filepath.Join(stage, "delta"), base, reserve, limit)
	reader.CloseWithError(stageErr)
	if err := errors.Join(stageErr, <-done); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := unix.Renameat2(unix.AT_FDCWD, filepath.Join(stage, "delta"), unix.AT_FDCWD, output, unix.RENAME_NOREPLACE); err != nil {
		return err
	}
	dir, err := os.Open(parent)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
