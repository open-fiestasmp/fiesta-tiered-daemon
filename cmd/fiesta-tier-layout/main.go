// fiesta-tier-layout relocates existing region directories while Paper is stopped.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/chunkylock"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/startup"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/transfer"
	"golang.org/x/sys/unix"
)

type config struct {
	startup.Layout
	ControlDirectory string `json:"control_directory"`
	ChunkyLock       string `json:"chunky_lock"`
	PaperService     string `json:"paper_service"`
}

func readConfig(path string) (config, error) {
	var cfg config
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return cfg, errors.New("config must be a clean absolute path")
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil || resolved != path {
		return cfg, errors.New("config cannot traverse symlinks")
	}
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return cfg, errors.New("cannot open private config")
	}
	f := os.NewFile(uintptr(fd), path)
	defer f.Close()
	var st unix.Stat_t
	if unix.Fstat(fd, &st) != nil || st.Mode&unix.S_IFMT != unix.S_IFREG ||
		st.Mode&0077 != 0 || st.Uid != uint32(os.Geteuid()) || st.Nlink != 1 {
		return cfg, errors.New("config must be an owned private regular file")
	}
	data, err := io.ReadAll(io.LimitReader(f, 16*1024+1))
	if err != nil || len(data) > 16*1024 {
		return cfg, errors.New("config is unreadable or too large")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&cfg); err != nil || decoder.Decode(&struct{}{}) != io.EOF {
		return config{}, errors.New("invalid layout config")
	}
	return cfg, nil
}

func run(ctx context.Context, path string, rollback bool) error {
	cfg, err := readConfig(path)
	if err != nil {
		return err
	}
	if cfg.PaperService == "" || !filepath.IsAbs(cfg.ChunkyLock) || filepath.Clean(cfg.ChunkyLock) != cfg.ChunkyLock {
		return errors.New("a managed Paper service and Chunky lock are required")
	}
	owner, err := startup.AcquireOwner(filepath.Join(cfg.State, "owner.lock"))
	if err != nil {
		return err
	}
	defer owner.Close()
	lock, err := chunkylock.Open(cfg.ChunkyLock)
	if err != nil {
		return err
	}
	roots := make(map[string]string, len(cfg.Visible))
	for dim, root := range cfg.Visible {
		roots[dim] = root
	}
	roots["overworld"], err = cfg.Layout.GuardRoot()
	if err != nil {
		return err
	}
	guard := &transfer.OfflinePaperGuard{Owner: owner, ControlDirectory: cfg.ControlDirectory,
		Roots: roots, Chunky: lock, Service: cfg.PaperService}
	return startup.RelocateLayout(ctx, owner, guard, cfg.Layout, rollback)
}

func main() {
	path := flag.String("config", "", "absolute path to private layout config")
	execute := flag.Bool("execute", false, "perform the offline directory moves")
	rollback := flag.Bool("rollback", false, "restore the original layout before runtime initialization")
	flag.Parse()
	if flag.NArg() != 0 || *path == "" || !*execute {
		flag.Usage()
		os.Exit(2)
	}
	if err := run(context.Background(), *path, *rollback); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
