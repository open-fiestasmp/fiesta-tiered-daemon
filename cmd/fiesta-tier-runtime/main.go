// fiesta-tier-runtime mounts a prepared world and accepts private control requests.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/sftptransport"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/tierdaemon"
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
	AllowRetirement  bool              `json:"allow_retirement"`
	Automatic        *struct {
		TargetFreeBytes uint64 `json:"target_free_bytes"`
		IntervalSeconds int64  `json:"interval_seconds"`
		RetireRetained  bool   `json:"retire_retained"`
	} `json:"automatic"`
	Remote struct {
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

func readConfig(path string) (tierdaemon.Config, error) {
	var raw config
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return tierdaemon.Config{}, errors.New("config must be a clean absolute path")
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil || resolved != path {
		return tierdaemon.Config{}, errors.New("config path cannot traverse symlinks")
	}
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return tierdaemon.Config{}, errors.New("cannot open private config")
	}
	file := os.NewFile(uintptr(fd), path)
	defer file.Close()
	var st unix.Stat_t
	if unix.Fstat(fd, &st) != nil || st.Mode&unix.S_IFMT != unix.S_IFREG ||
		st.Mode&0077 != 0 || st.Uid != uint32(os.Geteuid()) || st.Nlink != 1 {
		return tierdaemon.Config{}, errors.New("config must be an owned private regular file")
	}
	data, err := io.ReadAll(io.LimitReader(file, 16*1024+1))
	if err != nil || len(data) > 16*1024 {
		return tierdaemon.Config{}, errors.New("config is unreadable or too large")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&raw); err != nil {
		return tierdaemon.Config{}, errors.New("invalid runtime config")
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return tierdaemon.Config{}, errors.New("runtime config has trailing data")
	}
	cfg := tierdaemon.Config{
		StateDirectory: raw.StateDirectory, StagingRoot: raw.StagingRoot,
		ControlDirectory: raw.ControlDirectory, ChunkyLock: raw.ChunkyLock,
		PaperService: raw.PaperService, Backing: raw.Backing, Visible: raw.Visible,
		MinFreeBytes: raw.MinFreeBytes, Tier2LimitBytes: raw.Tier2LimitBytes, AllowPilot: raw.AllowPilot,
		AllowRetirement: raw.AllowRetirement,
		AccountRoot:     raw.Remote.AccountRoot,
		Remote: sftptransport.Config{Address: raw.Remote.Address, Username: raw.Remote.Username,
			IdentityFile: raw.Remote.IdentityFile, HostKeySHA256: raw.Remote.HostKeySHA256,
			HostKeyAlgorithm: raw.Remote.HostKeyAlgorithm, QuotaVolumeImage: raw.Remote.QuotaVolumeImage, QuotaDriverSHA256: raw.Remote.QuotaDriverSHA256, Root: raw.Remote.Root, ConnectTimeout: 5 * time.Second},
	}
	if raw.Automatic != nil {
		cfg.Automatic = &tierdaemon.AutomaticConfig{
			TargetFreeBytes: raw.Automatic.TargetFreeBytes,
			IntervalSeconds: raw.Automatic.IntervalSeconds,
			RetireRetained:  raw.Automatic.RetireRetained,
		}
	}
	return cfg, nil
}

type response struct {
	State       index.State      `json:"state,omitempty"`
	StoredBytes int64            `json:"stored_bytes,omitempty"`
	Plan        *tierdaemon.Plan `json:"plan,omitempty"`
	Error       string           `json:"error,omitempty"`
}

type planRequest struct {
	TargetFreeBytes uint64 `json:"target_free_bytes"`
}

type pilotRequest struct {
	Dimension string `json:"Dimension"`
	RegionX   *int64 `json:"RegionX"`
	RegionZ   *int64 `json:"RegionZ"`
}

type retirementRequest struct {
	Retire bool         `json:"retire"`
	Key    pilotRequest `json:"key"`
}

func privateState(path string) error {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return errors.New("state must be a clean absolute path")
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil || resolved != path {
		return errors.New("state must be a real directory")
	}
	var st unix.Stat_t
	if unix.Lstat(path, &st) != nil || st.Mode&unix.S_IFMT != unix.S_IFDIR ||
		st.Mode&0777 != 0700 || st.Uid != uint32(os.Geteuid()) {
		return errors.New("state must be an owned private directory")
	}
	return nil
}

func peerIsOwner(conn *net.UnixConn) error {
	raw, err := conn.SyscallConn()
	if err != nil {
		return err
	}
	var cred *unix.Ucred
	var sockErr error
	if err := raw.Control(func(fd uintptr) {
		cred, sockErr = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
	}); err != nil {
		return err
	}
	if sockErr != nil || cred == nil || cred.Uid != uint32(os.Geteuid()) {
		return errors.New("control peer has a different owner")
	}
	return nil
}

func handle(ctx context.Context, conn *net.UnixConn, runtime *tierdaemon.Runtime) {
	defer conn.Close()
	if peerIsOwner(conn) != nil {
		return
	}
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	scanner := bufio.NewScanner(conn)
	scanner.Buffer(make([]byte, 256), 1024)
	if !scanner.Scan() {
		return
	}
	data := scanner.Bytes()
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil || fields == nil {
		_ = json.NewEncoder(conn).Encode(response{Error: "invalid control request"})
		return
	}
	var reply response
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if _, ok := fields["retire"]; ok {
		var request retirementRequest
		if err := decoder.Decode(&request); err != nil || !request.Retire || request.Key.Dimension == "" ||
			request.Key.RegionX == nil || request.Key.RegionZ == nil {
			reply.Error = "invalid retirement request"
		} else if size, err := runtime.Retire(ctx, index.Key{Dimension: request.Key.Dimension,
			RegionX: *request.Key.RegionX, RegionZ: *request.Key.RegionZ}); err != nil {
			reply.Error = err.Error()
		} else {
			reply.StoredBytes = size
		}
	} else if _, ok := fields["target_free_bytes"]; ok {
		var request planRequest
		if err := decoder.Decode(&request); err != nil || request.TargetFreeBytes == 0 {
			reply.Error = "invalid plan request"
		} else if plan, err := runtime.Plan(ctx, request.TargetFreeBytes); err != nil {
			reply.Error = err.Error()
		} else {
			reply.Plan = &plan
		}
	} else {
		var request pilotRequest
		if err := decoder.Decode(&request); err != nil || request.Dimension == "" || request.RegionX == nil || request.RegionZ == nil {
			reply.Error = "invalid pilot request"
		} else if result, err := runtime.Pilot(ctx, index.Key{Dimension: request.Dimension, RegionX: *request.RegionX, RegionZ: *request.RegionZ}); err != nil {
			reply.Error = err.Error()
		} else {
			reply.State, reply.StoredBytes = result.State, result.StoredBytes
		}
	}
	_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	_ = json.NewEncoder(conn).Encode(reply)
}

// Retain the process and its mounts if Paper is still running or unmounting
// fails. An operator can stop Paper and resolve the failure before retrying.
func closeRuntime(runtime *tierdaemon.Runtime) {
	if runtime == nil {
		return
	}
	for {
		if err := runtime.Close(); err != nil {
			fmt.Fprintln(os.Stderr, "runtime remains active until cleanup succeeds:", err)
			time.Sleep(10 * time.Second)
			continue
		}
		return
	}
}

func serve(ctx context.Context, filename string) error {
	cfg, err := readConfig(filename)
	if err != nil {
		return err
	}
	if err := privateState(cfg.StateDirectory); err != nil {
		return err
	}
	path := filepath.Join(cfg.StateDirectory, "tier-control.sock")
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		return errors.New("control socket path already exists or cannot be inspected; review before starting")
	}
	runtime, err := tierdaemon.Start(ctx, cfg)
	if err != nil {
		closeRuntime(runtime)
		return err
	}
	defer closeRuntime(runtime)
	if cfg.Automatic != nil {
		autoCtx, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			err := runtime.RunAutomatic(autoCtx, func(event tierdaemon.AutomaticEvent) {
				fmt.Fprintf(os.Stderr, "automatic state=%s region=%v bytes=%d error=%v\n", event.State, event.Key, event.Bytes, event.Error)
			})
			if err != nil {
				fmt.Fprintln(os.Stderr, "automatic transfers stopped:", err)
			}
		}()
		defer func() { cancel(); <-done }()
	}
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		return fmt.Errorf("listen on private control socket: %w", err)
	}
	defer listener.Close()
	if err := os.Chmod(path, 0600); err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, func() { _ = listener.Close() })
	defer stop()
	for {
		conn, err := listener.AcceptUnix()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		handle(ctx, conn, runtime)
	}
}

func controlRequest(ctx context.Context, state string, request any, output io.Writer) error {
	if err := privateState(state); err != nil {
		return err
	}
	path := filepath.Join(state, "tier-control.sock")
	var st unix.Stat_t
	if unix.Lstat(path, &st) != nil || st.Mode&unix.S_IFMT != unix.S_IFSOCK ||
		st.Mode&0777 != 0600 || st.Uid != uint32(os.Geteuid()) || st.Nlink != 1 {
		return errors.New("private control socket unavailable")
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", path)
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := peerIsOwner(conn.(*net.UnixConn)); err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	if err := json.NewEncoder(conn).Encode(request); err != nil {
		return err
	}
	var reply response
	if err := json.NewDecoder(io.LimitReader(conn, 8192)).Decode(&reply); err != nil {
		return err
	}
	if reply.Error != "" {
		return errors.New(reply.Error)
	}
	return json.NewEncoder(output).Encode(reply)
}

func pilot(ctx context.Context, state string, key index.Key, output io.Writer) error {
	return controlRequest(ctx, state, key, output)
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: fiesta-tier-runtime serve|pilot|retire|plan [flags]")
		os.Exit(2)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	flags := flag.NewFlagSet(os.Args[1], flag.ExitOnError)
	execute := flags.Bool("execute", false, "explicitly authorize this operation")
	var err error
	switch os.Args[1] {
	case "serve":
		path := flags.String("config", "", "absolute private config path")
		_ = flags.Parse(os.Args[2:])
		if !*execute || *path == "" || flags.NArg() != 0 {
			flags.Usage()
			os.Exit(2)
		}
		err = serve(ctx, *path)
	case "pilot", "retire":
		state := flags.String("state", "", "absolute private state directory")
		dimension := flags.String("dimension", "", "overworld, nether or end")
		x := flags.Int64("x", 0, "region X coordinate")
		z := flags.Int64("z", 0, "region Z coordinate")
		_ = flags.Parse(os.Args[2:])
		coordinates := make(map[string]bool)
		flags.Visit(func(f *flag.Flag) { coordinates[f.Name] = true })
		if !*execute || *state == "" || *dimension == "" || !coordinates["x"] || !coordinates["z"] || flags.NArg() != 0 {
			flags.Usage()
			os.Exit(2)
		}
		key := index.Key{Dimension: *dimension, RegionX: *x, RegionZ: *z}
		if os.Args[1] == "retire" {
			err = controlRequest(ctx, *state, retirementRequest{Retire: true, Key: pilotRequest{
				Dimension: key.Dimension, RegionX: &key.RegionX, RegionZ: &key.RegionZ}}, os.Stdout)
		} else {
			err = pilot(ctx, *state, key, os.Stdout)
		}
	case "plan":
		state := flags.String("state", "", "absolute private state directory")
		target := flags.Uint64("target-free-bytes", 0, "desired local free space in bytes")
		_ = flags.Parse(os.Args[2:])
		if *state == "" || *target == 0 || flags.NArg() != 0 || *execute {
			flags.Usage()
			os.Exit(2)
		}
		err = controlRequest(ctx, *state, planRequest{TargetFreeBytes: *target}, os.Stdout)
	default:
		fmt.Fprintln(os.Stderr, "expected serve, pilot, retire or plan")
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
