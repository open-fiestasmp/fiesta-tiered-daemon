//go:build linux

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/chunkylock"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/localspace"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/sftpstore"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/sftptransport"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/startup"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/tierexport"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/transfer"
)

// streamSnapshot uses one bounded recall stage and sends the archive to the
// caller. Paper and all other writers must remain stopped for the whole run.
func streamSnapshot(ctx context.Context, configPath, parent string, output io.Writer) (err error) {
	cfg, err := readConfig(configPath)
	if err != nil {
		return err
	}
	if err := privateParent(parent); err != nil {
		return err
	}
	protected := append([]string{cfg.StateDirectory, cfg.ControlDirectory, cfg.StagingRoot, cfg.ChunkyLock}, values(cfg.Backing)...)
	protected = append(protected, values(cfg.Visible)...)
	for _, path := range protected {
		if !filepath.IsAbs(path) || filepath.Clean(path) != path || overlaps(parent, path) {
			return errors.New("scratch parent must be separate from runtime paths")
		}
	}
	ownerPath := filepath.Join(cfg.StateDirectory, "owner.lock")
	if _, err := os.Lstat(ownerPath); err != nil {
		return errors.New("existing lifecycle lock is required")
	}
	owner, err := startup.AcquireOwner(ownerPath)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, owner.Close()) }()
	lock, err := chunkylock.Open(cfg.ChunkyLock)
	if err != nil {
		return err
	}
	guard := &transfer.OfflinePaperGuard{Owner: owner, ControlDirectory: cfg.ControlDirectory,
		Roots: cfg.Backing, Chunky: lock, Service: cfg.PaperService}
	session, err := guard.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, session.Close()) }()
	db, err := index.OpenReadOnly(filepath.Join(cfg.StateDirectory, "region-index.db"), cfg.Tier2LimitBytes)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	plan, err := tierexport.Plan(ctx, db, cfg.Backing)
	if err != nil {
		return err
	}
	remote := cfg.Remote
	store, err := sftpstore.NewWithLimit(sftptransport.Config{
		Address: remote.Address, Username: remote.Username, IdentityFile: remote.IdentityFile,
		HostKeySHA256: remote.HostKeySHA256, HostKeyAlgorithm: remote.HostKeyAlgorithm,
		QuotaVolumeImage: remote.QuotaVolumeImage, QuotaDriverSHA256: remote.QuotaDriverSHA256,
		Root: remote.Root, ConnectTimeout: 5 * time.Second,
	}, remote.AccountRoot, cfg.Tier2LimitBytes)
	if err != nil {
		return err
	}
	scratch, err := os.MkdirTemp(parent, ".tier-stream-")
	if err != nil {
		return err
	}
	stage := filepath.Join(scratch, "stage")
	if err := os.Mkdir(stage, 0700); err != nil {
		return err
	}
	ledger, err := localspace.Open(filepath.Join(scratch, "space.db"), cfg.MinFreeBytes)
	if err != nil {
		return err
	}
	streamErr := tierexport.Stream(ctx, plan, store, ledger, stage, cfg.Backing, cfg.Visible, output)
	pending, listErr := ledger.List(context.Background())
	closeErr := ledger.Close()
	if streamErr != nil || listErr != nil || closeErr != nil || len(pending) != 0 {
		return errors.Join(fmt.Errorf("stream incomplete; private scratch retained at %s", scratch), streamErr, listErr, closeErr)
	}
	for _, path := range []string{stage, filepath.Join(scratch, "space.db"), filepath.Join(scratch, "space.db.lock")} {
		err = errors.Join(err, os.Remove(path))
	}
	if err == nil {
		err = os.Remove(scratch)
	}
	return err
}
