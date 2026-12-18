//go:build linux

// fiesta-tier-export creates a verified offline export while Paper is stopped.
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
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/chunkylock"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/localspace"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/sftpstore"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/sftptransport"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/startup"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/tierexport"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/transfer"
	"golang.org/x/sys/unix"
)

type config struct {
	StateDirectory   string            `json:"state_directory"`
	StagingRoot      string            `json:"staging_root"`
	ControlDirectory string            `json:"control_directory"`
	ChunkyLock       string            `json:"chunky_lock"`
	PaperService     string            `json:"paper_service"`
	Backing          map[string]string `json:"backing"`
	Visible          map[string]string `json:"visible"`
	MinFreeBytes     uint64            `json:"min_free_bytes"`
	Tier2LimitBytes  int64             `json:"tier2_limit_bytes"`
	AllowPilot       bool              `json:"allow_pilot"`
	Automatic        json.RawMessage   `json:"automatic"`
	Remote           struct {
		Address           string `json:"address"`
		Username          string `json:"username"`
		IdentityFile      string `json:"identity_file"`
		HostKeySHA256     string `json:"host_key_sha256"`
		HostKeyAlgorithm  string `json:"host_key_algorithm"`
		QuotaVolumeImage  string `json:"quota_volume_image"`
		QuotaDriverSHA256 string `json:"quota_driver_sha256"`
		Root              string `json:"tier_root"`
		AccountRoot       string `json:"account_root"`
	} `json:"remote"`
}

func readConfig(path string) (config, error) {
	var cfg config
	resolved, err := filepath.EvalSymlinks(path)
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || err != nil || resolved != path {
		return cfg, errors.New("config must be a clean absolute path without symlinks")
	}
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return cfg, errors.New("cannot open private config")
	}
	file := os.NewFile(uintptr(fd), path)
	defer file.Close()
	var st unix.Stat_t
	if unix.Fstat(fd, &st) != nil || st.Mode&unix.S_IFMT != unix.S_IFREG ||
		st.Mode&0077 != 0 || st.Uid != uint32(os.Geteuid()) || st.Nlink != 1 {
		return cfg, errors.New("config must be a private owned regular file")
	}
	data, err := io.ReadAll(io.LimitReader(file, 16*1024+1))
	if err != nil || len(data) > 16*1024 {
		return cfg, errors.New("config is unreadable or too large")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&cfg) != nil || decoder.Decode(&struct{}{}) != io.EOF {
		return cfg, errors.New("invalid runtime config")
	}
	if cfg.MinFreeBytes < 15<<30 || len(cfg.Backing) != 3 || len(cfg.Visible) != 3 {
		return cfg, errors.New("three backing roots and a reserve of at least 15 GiB are required")
	}
	if _, err := index.Tier2LimitsFor(cfg.Tier2LimitBytes); err != nil {
		return cfg, err
	}
	return cfg, nil
}

func privateParent(path string) error {
	resolved, err := filepath.EvalSymlinks(path)
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || err != nil || resolved != path {
		return errors.New("output parent must be a clean absolute path without symlinks")
	}
	var st unix.Stat_t
	if unix.Lstat(path, &st) != nil || st.Mode&unix.S_IFMT != unix.S_IFDIR ||
		st.Mode&0777 != 0700 || st.Uid != uint32(os.Geteuid()) {
		return errors.New("output parent must be an owned private directory")
	}
	return nil
}

func overlaps(a, b string) bool {
	return a == b || strings.HasPrefix(a, strings.TrimSuffix(b, "/")+"/") ||
		strings.HasPrefix(b, strings.TrimSuffix(a, "/")+"/")
}

func run(ctx context.Context, configPath, output string, execute, snapshot bool) (count int, err error) {
	cfg, err := readConfig(configPath)
	if err != nil {
		return 0, err
	}
	if !filepath.IsAbs(output) || filepath.Clean(output) != output || output == "/" {
		return 0, errors.New("output must be a clean absolute path")
	}
	parent := filepath.Dir(output)
	if err := privateParent(parent); err != nil {
		return 0, err
	}
	protected := append([]string{cfg.StateDirectory, cfg.ControlDirectory, cfg.StagingRoot, cfg.ChunkyLock}, values(cfg.Backing)...)
	protected = append(protected, values(cfg.Visible)...)
	for _, path := range protected {
		if !filepath.IsAbs(path) || filepath.Clean(path) != path || overlaps(parent, path) {
			return 0, errors.New("output parent must be separate from runtime paths")
		}
	}
	if _, err := os.Lstat(output); !errors.Is(err, os.ErrNotExist) {
		return 0, errors.New("output already exists or cannot be inspected")
	}
	ownerPath := filepath.Join(cfg.StateDirectory, "owner.lock")
	if _, err := os.Lstat(ownerPath); err != nil {
		return 0, errors.New("existing lifecycle lock is required")
	}
	owner, err := startup.AcquireOwner(ownerPath)
	if err != nil {
		return 0, err
	}
	defer func() { err = errors.Join(err, owner.Close()) }()
	lock, err := chunkylock.Open(cfg.ChunkyLock)
	if err != nil {
		return 0, err
	}
	guard := &transfer.OfflinePaperGuard{Owner: owner, ControlDirectory: cfg.ControlDirectory,
		Roots: cfg.Backing, Chunky: lock, Service: cfg.PaperService}
	session, err := guard.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { err = errors.Join(err, session.Close()) }()
	db, err := index.OpenReadOnly(filepath.Join(cfg.StateDirectory, "region-index.db"), cfg.Tier2LimitBytes)
	if err != nil {
		return 0, err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	plan, err := tierexport.Plan(ctx, db, cfg.Backing)
	if err != nil {
		return 0, err
	}
	if snapshot {
		if _, err := tierexport.CheckSnapshotSpace(ctx, db, plan, cfg.Backing, cfg.Visible, parent, cfg.MinFreeBytes); err != nil {
			return 0, err
		}
	}
	if !execute {
		return len(plan), nil
	}
	remote := cfg.Remote
	store, err := sftpstore.NewWithLimit(sftptransport.Config{
		Address: remote.Address, Username: remote.Username, IdentityFile: remote.IdentityFile,
		HostKeySHA256: remote.HostKeySHA256, HostKeyAlgorithm: remote.HostKeyAlgorithm,
		QuotaVolumeImage: remote.QuotaVolumeImage, QuotaDriverSHA256: remote.QuotaDriverSHA256,
		Root: remote.Root, ConnectTimeout: 5 * time.Second,
	}, remote.AccountRoot, cfg.Tier2LimitBytes)
	if err != nil {
		return 0, err
	}
	scratch, err := os.MkdirTemp(parent, ".tier-export-stage-")
	if err != nil {
		return 0, err
	}
	stage := filepath.Join(scratch, "stage")
	if err := os.Mkdir(stage, 0700); err != nil {
		return 0, err
	}
	ledger, err := localspace.Open(filepath.Join(scratch, "space.db"), cfg.MinFreeBytes)
	if err != nil {
		return 0, err
	}
	partial, err := os.MkdirTemp(parent, ".tier-export-partial-")
	if err != nil {
		return 0, errors.Join(err, ledger.Close())
	}
	var exportErr error
	if snapshot {
		exportErr = tierexport.ExportSnapshot(ctx, plan, store, ledger, stage, partial)
	} else {
		exportErr = tierexport.Export(ctx, plan, store, ledger, stage, partial)
	}
	if exportErr == nil && snapshot {
		exportErr = tierexport.CaptureLocal(ctx, cfg.Backing, cfg.Visible, partial, cfg.MinFreeBytes)
		if exportErr == nil {
			exportErr = tierexport.VerifySnapshot(ctx, partial)
		}
	}
	pending, listErr := ledger.List(context.Background())
	closeErr := ledger.Close()
	if exportErr != nil || listErr != nil || closeErr != nil || len(pending) != 0 {
		return 0, errors.Join(errors.New("export incomplete; private staging retained for review"), exportErr, listErr, closeErr)
	}
	if err := tierexport.Publish(partial, output); err != nil {
		return 0, err
	}
	// Remove only the files created by this invocation. An unexpected entry
	// leaves the private scratch directory for inspection.
	var cleanupErr error
	for _, path := range []string{stage, filepath.Join(scratch, "space.db"), filepath.Join(scratch, "space.db.lock")} {
		cleanupErr = errors.Join(cleanupErr, os.Remove(path))
	}
	if cleanupErr == nil {
		cleanupErr = os.Remove(scratch)
	}
	if cleanupErr != nil {
		return len(plan), fmt.Errorf("export published, scratch cleanup incomplete: %w", cleanupErr)
	}
	return len(plan), nil
}

func values(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for _, value := range m {
		out = append(out, value)
	}
	return out
}

func main() {
	configPath := flag.String("config", "", "private runtime config")
	output := flag.String("output", "", "new export directory under a private parent")
	execute := flag.Bool("execute", false, "download and publish the export")
	snapshot := flag.Bool("snapshot", false, "include local world files and verify the full offline snapshot")
	stream := flag.Bool("stream", false, "write a snapshot tar to standard output")
	verifyStream := flag.Bool("verify-stream", false, "verify a snapshot tar from standard input")
	restoreStream := flag.Bool("restore-stream", false, "restore a snapshot tar from standard input into a new directory")
	receiveStream := flag.Bool("receive-stream", false, "retain and verify a snapshot tar in a new file")
	deltaStream := flag.Bool("delta-stream", false, "verify a snapshot tar and stage changed Git blobs")
	captureDelta := flag.Bool("capture-delta", false, "capture and stage an offline snapshot against a Git tree")
	baseTree := flag.String("base-tree", "", "private JSON map of snapshot paths to pinned Git blob IDs")
	reserve := flag.Uint64("reserve-bytes", 0, "minimum free disk space during a stream restore")
	limit := flag.Uint64("max-bytes", 0, "maximum total file bytes in a stream restore")
	scratch := flag.String("scratch-parent", "", "private directory for bounded stream staging")
	flag.Parse()
	if *captureDelta {
		if flag.NArg() != 0 || *configPath == "" || *output == "" || *baseTree == "" ||
			!*execute || *snapshot || *stream || *verifyStream || *restoreStream || *receiveStream ||
			*deltaStream || *scratch == "" || *reserve < 15<<30 || *limit == 0 {
			flag.Usage()
			os.Exit(2)
		}
		base, err := readBaseTree(*baseTree)
		if err == nil {
			ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
			err = captureDeltaSnapshot(ctx, *configPath, *scratch, *output, base, *reserve, *limit)
			cancel()
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		fmt.Fprintln(os.Stderr, "offline snapshot verified and changed blobs staged")
		return
	}
	if *deltaStream {
		if flag.NArg() != 0 || *configPath != "" || *output == "" || *baseTree == "" || *execute ||
			*snapshot || *stream || *verifyStream || *restoreStream || *receiveStream ||
			*scratch != "" || *reserve < 15<<30 || *limit == 0 {
			flag.Usage()
			os.Exit(2)
		}
		base, err := readBaseTree(*baseTree)
		if err == nil {
			err = tierexport.StageDeltaStream(context.Background(), os.Stdin, *output, base, *reserve, *limit)
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		fmt.Fprintln(os.Stderr, "snapshot verified and changed blobs staged")
		return
	}
	if *baseTree != "" {
		flag.Usage()
		os.Exit(2)
	}
	if *restoreStream || *receiveStream {
		if (*restoreStream && *receiveStream) || flag.NArg() != 0 || *configPath != "" || *output == "" || *execute || *snapshot || *stream || *verifyStream ||
			*scratch != "" || *reserve < 15<<30 || *limit == 0 {
			flag.Usage()
			os.Exit(2)
		}
		ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer cancel()
		if *receiveStream {
			digest, err := tierexport.ReceiveStream(ctx, os.Stdin, *output, *reserve, *limit)
			if err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
			fmt.Println(digest)
			return
		}
		if err := tierexport.RestoreStream(ctx, os.Stdin, *output, *reserve, *limit); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		fmt.Fprintln(os.Stderr, "snapshot restored and verified in a new directory")
		return
	}
	if *reserve != 0 || *limit != 0 {
		flag.Usage()
		os.Exit(2)
	}
	if *verifyStream {
		if flag.NArg() != 0 || *configPath != "" || *output != "" || *execute || *snapshot || *stream || *scratch != "" {
			flag.Usage()
			os.Exit(2)
		}
		if err := tierexport.VerifyStream(context.Background(), os.Stdin); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		fmt.Fprintln(os.Stderr, "snapshot stream verified")
		return
	}
	if flag.NArg() != 0 || *configPath == "" ||
		(*stream && (!*execute || *output != "" || *snapshot || *scratch == "")) ||
		(!*stream && (*output == "" || *scratch != "")) {
		flag.Usage()
		os.Exit(2)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	if *stream {
		// A closed pipe must return an error so the recall stage is cleaned up.
		signal.Ignore(syscall.SIGPIPE)
		if err := streamSnapshot(ctx, *configPath, *scratch, os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	count, err := run(ctx, *configPath, *output, *execute, *snapshot)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if *execute {
		if *snapshot {
			fmt.Printf("published verified offline snapshot with %d remote region bundles\n", count)
		} else {
			fmt.Printf("published %d remote region bundles\n", count)
		}
	} else {
		fmt.Printf("plan verified for %d remote region bundles; no export written\n", count)
	}
}
