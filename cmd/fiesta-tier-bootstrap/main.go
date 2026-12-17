// fiesta-tier-bootstrap builds an index of local regions while Paper is stopped.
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
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/startup"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/transfer"
	"golang.org/x/sys/unix"
)

type config struct {
	StateDirectory   string            `json:"state_directory"`
	ControlDirectory string            `json:"control_directory"`
	ChunkyLock       string            `json:"chunky_lock"`
	PaperService     string            `json:"paper_service"`
	Roots            map[string]string `json:"roots"`
	Tier2LimitBytes  int64             `json:"tier2_limit_bytes"`
}

func readConfig(path string) (config, error) {
	var cfg config
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return cfg, errors.New("config must be a clean absolute path")
	}
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return cfg, errors.New("cannot open private config")
	}
	file := os.NewFile(uintptr(fd), path)
	defer file.Close()
	var st unix.Stat_t
	if unix.Fstat(fd, &st) != nil || st.Mode&unix.S_IFMT != unix.S_IFREG ||
		st.Mode&0077 != 0 || st.Uid != uint32(os.Geteuid()) || st.Nlink != 1 {
		return cfg, errors.New("config must be an owned private regular file")
	}
	data, err := io.ReadAll(io.LimitReader(file, 16*1024+1))
	if err != nil || len(data) > 16*1024 {
		return cfg, errors.New("config is unreadable or too large")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&cfg); err != nil || decoder.Decode(&struct{}{}) != io.EOF {
		return config{}, errors.New("invalid bootstrap config")
	}
	return cfg, nil
}

func realDirectory(path string) error {
	if !filepath.IsAbs(path) || path == "/" || filepath.Clean(path) != path {
		return errors.New("directory must be a clean absolute path")
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil || resolved != path {
		return errors.New("directory must exist without symlinks")
	}
	info, err := os.Lstat(path)
	if err != nil || !info.IsDir() {
		return errors.New("directory is unavailable")
	}
	return nil
}

func validate(cfg config) error {
	if _, err := index.Tier2LimitsFor(cfg.Tier2LimitBytes); err != nil {
		return err
	}
	for _, dir := range []string{cfg.StateDirectory, cfg.ControlDirectory} {
		if err := realDirectory(dir); err != nil {
			return err
		}
	}
	if cfg.PaperService == "" || !filepath.IsAbs(cfg.ChunkyLock) || filepath.Clean(cfg.ChunkyLock) != cfg.ChunkyLock ||
		len(cfg.Roots) != 3 {
		return errors.New("Paper service, Chunky lock and all three dimension roots are required")
	}
	dirs := []string{cfg.StateDirectory, cfg.ControlDirectory}
	for _, dimension := range []string{"overworld", "nether", "end"} {
		root := cfg.Roots[dimension]
		if err := realDirectory(root); err != nil {
			return fmt.Errorf("%s: %w", dimension, err)
		}
		dirs = append(dirs, root)
	}
	for i, a := range dirs {
		for _, b := range dirs[:i] {
			if a == b || len(a) > len(b) && a[:len(b)+1] == b+string(os.PathSeparator) ||
				len(b) > len(a) && b[:len(a)+1] == a+string(os.PathSeparator) {
				return errors.New("state, control and dimension directories must be disjoint")
			}
		}
	}
	return nil
}

func run(ctx context.Context, path string, output io.Writer) (err error) {
	cfg, err := readConfig(path)
	if err != nil {
		return err
	}
	if err := validate(cfg); err != nil {
		return err
	}
	owner, err := startup.AcquireOwner(filepath.Join(cfg.StateDirectory, "owner.lock"))
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, owner.Close()) }()
	lock, err := chunkylock.Open(cfg.ChunkyLock)
	if err != nil {
		return err
	}
	guard := &transfer.OfflinePaperGuard{
		Owner: owner, ControlDirectory: cfg.ControlDirectory, Roots: cfg.Roots,
		Chunky: lock, Service: cfg.PaperService,
	}
	// Check the stopped-service and writer barriers before opening the index.
	permit, err := guard.AcquireOffline(ctx, cfg.Roots["overworld"], index.Key{Dimension: "overworld"})
	if err != nil {
		return err
	}
	db, openErr := index.OpenWithOptions(filepath.Join(cfg.StateDirectory, "region-index.db"), index.Options{Tier2LimitBytes: cfg.Tier2LimitBytes})
	if err := errors.Join(openErr, permit.Close()); err != nil {
		if db != nil {
			_ = db.Close()
		}
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	for _, dimension := range []string{"overworld", "nether", "end"} {
		result, err := startup.BootstrapDimension(ctx, owner, guard, db, cfg.Roots[dimension], dimension)
		if err != nil {
			return fmt.Errorf("%s bootstrap: %w", dimension, err)
		}
		if err := json.NewEncoder(output).Encode(struct {
			Dimension string `json:"dimension"`
			Inserted  int    `json:"inserted"`
			Existing  int    `json:"existing"`
		}{dimension, result.Inserted, result.Existing}); err != nil {
			return err
		}
	}
	return nil
}

func main() {
	path := flag.String("config", "", "absolute path to private bootstrap config")
	execute := flag.Bool("execute", false, "write the index while Paper and all world writers are stopped")
	flag.Parse()
	if flag.NArg() != 0 || *path == "" || !*execute {
		flag.Usage()
		os.Exit(2)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := run(ctx, *path, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
