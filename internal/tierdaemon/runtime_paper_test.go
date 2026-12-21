//go:build linux

package tierdaemon

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/chunkylock"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/sftpstore"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/sftptransport"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/startup"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/transfer"
	"golang.org/x/sys/unix"
)

func runtimeVolumeTestConfig(t *testing.T, filename string) (sftptransport.Config, string, int64) {
	t.Helper()
	if !filepath.IsAbs(filename) || filepath.Clean(filename) != filename {
		t.Fatal("volume test config must be a clean absolute path")
	}
	fd, err := unix.Open(filename, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal("cannot open private volume test config")
	}
	f := os.NewFile(uintptr(fd), filename)
	defer f.Close()
	var st unix.Stat_t
	if unix.Fstat(fd, &st) != nil || st.Mode&unix.S_IFMT != unix.S_IFREG || st.Mode&0077 != 0 ||
		st.Uid != uint32(os.Geteuid()) || st.Nlink != 1 {
		t.Fatal("volume test config must be an owned private regular file")
	}
	var raw struct {
		Address          string `json:"address"`
		Username         string `json:"username"`
		IdentityFile     string `json:"identity_file"`
		HostKeySHA256    string `json:"host_key_sha256"`
		HostKeyAlgorithm string `json:"host_key_algorithm"`
		VolumeImage      string `json:"quota_volume_image"`
		DriverSHA256     string `json:"quota_driver_sha256"`
		AccountRoot      string `json:"account_root"`
		TierRoot         string `json:"tier_root"`
		Limit            int64  `json:"tier2_limit_bytes"`
	}
	decoder := json.NewDecoder(io.LimitReader(f, 16*1024))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&raw) != nil || decoder.Decode(&struct{}{}) != io.EOF || raw.VolumeImage == "" ||
		raw.AccountRoot == "" || raw.AccountRoot != raw.TierRoot {
		t.Fatal("invalid dedicated volume test config")
	}
	limits, err := index.Tier2LimitsFor(raw.Limit)
	if err != nil || limits.Hard != raw.Limit {
		t.Fatal("an explicit dedicated volume limit is required")
	}
	remote := sftptransport.Config{Address: raw.Address, Username: raw.Username, IdentityFile: raw.IdentityFile,
		HostKeySHA256: raw.HostKeySHA256, HostKeyAlgorithm: raw.HostKeyAlgorithm, Root: raw.TierRoot,
		QuotaVolumeImage: raw.VolumeImage, QuotaDriverSHA256: raw.DriverSHA256, ConnectTimeout: 5 * time.Second}
	if err := remote.Validate(); err != nil {
		t.Fatal("invalid dedicated volume transport")
	}
	return remote, raw.AccountRoot, limits.Hard
}

// This test requires a private mount namespace and a disposable Paper service.
// The optional dedicated-volume config uses only a unique synthetic region.
func TestRuntimePaperSFTPDisposable(t *testing.T) {
	if os.Getenv("FIESTA_TEST_RUNTIME_E2E") != "1" {
		t.Skip("requires the disposable runtime integration fixture")
	}
	volumeConfig := os.Getenv("FIESTA_TEST_RUNTIME_VOLUME_CONFIG")
	if os.Geteuid() != 0 || (volumeConfig == "" && os.Getenv("FIESTA_TEST_QUOTA_SFTP") != "1") ||
		os.Getenv("FIESTA_TEST_FUSE") != "1" || os.Getenv("FIESTA_PARENT_MNT_NS") == "" {
		t.Fatal("disposable root, FUSE and quota fixture required")
	}
	ns, err := os.Readlink("/proc/self/ns/mnt")
	if err != nil || ns == os.Getenv("FIESTA_PARENT_MNT_NS") {
		t.Fatal("private mount namespace required")
	}
	remote := sftptransport.Config{
		Address: os.Getenv("FIESTA_TEST_SFTP_ADDRESS"), Username: os.Getenv("FIESTA_TEST_SFTP_USER"),
		IdentityFile: os.Getenv("FIESTA_TEST_SFTP_IDENTITY"), HostKeySHA256: os.Getenv("FIESTA_TEST_SFTP_FINGERPRINT"),
		HostKeyAlgorithm: "ssh-ed25519", Root: os.Getenv("FIESTA_TEST_SFTP_ROOT"), ConnectTimeout: 5 * time.Second,
	}
	account := os.Getenv("FIESTA_TEST_SFTP_ACCOUNT")
	var limit int64
	if volumeConfig != "" {
		remote, account, limit = runtimeVolumeTestConfig(t, volumeConfig)
	} else {
		host, _, err := net.SplitHostPort(remote.Address)
		if err != nil || host != "127.0.0.1" || !strings.HasPrefix(account, "/tmp/fiesta-tier-e2e.") ||
			remote.Root != filepath.Join(account, "regions") {
			t.Fatal("only the disposable loopback account is allowed")
		}
	}
	jar := os.Getenv("FIESTA_TEST_PAPER_JAR")
	if !filepath.IsAbs(jar) {
		t.Fatal("absolute disposable Paper jar required")
	}
	base, err := os.MkdirTemp(os.Getenv("FIESTA_TEST_LOCAL_ROOT"), "ft-runtime-")
	if err != nil {
		t.Fatal(err)
	}
	safeToRemove := true
	defer func() {
		if safeToRemove {
			_ = os.RemoveAll(base)
		} else {
			t.Errorf("retaining disposable files after incomplete cleanup: %s", base)
		}
	}()
	mkdir := func(path string) {
		t.Helper()
		if err := os.MkdirAll(path, 0700); err != nil {
			t.Fatal(err)
		}
	}
	write := func(path string, data []byte) {
		t.Helper()
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	server := filepath.Join(base, "server")
	cfg := Config{
		StateDirectory: filepath.Join(base, "state"), StagingRoot: filepath.Join(base, "stage"),
		ControlDirectory: filepath.Join(base, "control"), ChunkyLock: filepath.Join(base, "chunky.lock"),
		PaperService: fmt.Sprintf("fiesta-runtime-test-%d.service", os.Getpid()),
		Backing:      map[string]string{}, Visible: map[string]string{}, Remote: remote, AccountRoot: account,
		MinFreeBytes: 15 << 30, AllowPilot: true, AllowRetirement: os.Getenv("FIESTA_TEST_RETIREMENT") == "1", Tier2LimitBytes: limit,
	}
	if raw := os.Getenv("FIESTA_TEST_TIER2_LIMIT_BYTES"); raw != "" {
		cfg.Tier2LimitBytes, err = strconv.ParseInt(raw, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := index.Tier2LimitsFor(cfg.Tier2LimitBytes); err != nil {
			t.Fatal(err)
		}
	}
	for _, dir := range []string{server, cfg.StateDirectory, cfg.StagingRoot, cfg.ControlDirectory} {
		mkdir(dir)
	}
	cfg.Visible["overworld"] = filepath.Join(server, "world")
	cfg.Visible["nether"] = filepath.Join(server, "world_nether", "DIM-1")
	cfg.Visible["end"] = filepath.Join(server, "world_the_end", "DIM1")
	for _, dim := range dimensions {
		cfg.Backing[dim] = filepath.Join(base, "backing", dim)
		mkdir(cfg.Backing[dim])
		for _, component := range components {
			mkdir(filepath.Join(cfg.Visible[dim], component))
		}
	}
	write(cfg.ChunkyLock, nil)
	write(filepath.Join(cfg.ControlDirectory, "control.lock"), nil)
	key := index.Key{Dimension: "overworld", RegionX: 303, RegionZ: 303}
	var remoteStore *sftpstore.Store
	if volumeConfig != "" {
		coordinate := 100_000_000 + time.Now().UnixNano()%100_000_000
		key.RegionX, key.RegionZ = coordinate, -coordinate
		remoteStore, err = sftpstore.NewWithLimit(remote, account, limit)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := remoteStore.Verify(context.Background(), key, strings.Repeat("a", 64)); !errors.Is(err, objectstore.ErrObjectAbsent) {
			t.Fatalf("synthetic remote region is not confirmed absent: %v", err)
		}
	}
	terrain := make([]byte, 3*4096)
	terrain[2], terrain[3] = 2, 1
	binary.BigEndian.PutUint32(terrain[8192:8196], 1)
	terrain[8196] = 0x82
	regionName := fmt.Sprintf("r.%d.%d.mca", key.RegionX, key.RegionZ)
	chunkName := fmt.Sprintf("c.%d.%d.mcc", key.RegionX*32, key.RegionZ*32)
	files := map[string][]byte{
		"region/" + regionName: terrain, "region/" + chunkName: []byte("oversized chunk fixture"),
		"entities/" + regionName: make([]byte, 8192), "poi/" + regionName: make([]byte, 8192),
	}
	for name, data := range files {
		write(filepath.Join(cfg.Visible["overworld"], name), data)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	_ = listener.Close()
	write(filepath.Join(server, "eula.txt"), []byte("eula=true\n"))
	write(filepath.Join(server, "server.properties"), []byte(fmt.Sprintf(
		"server-ip=127.0.0.1\nserver-port=%d\nonline-mode=false\nlevel-name=world\nview-distance=3\nsimulation-distance=3\nenable-query=false\nenable-rcon=false\n", port)))

	// A transient unit gives the real offline guard a real service state.
	// nsenter makes the disposable JVM see only this test's mount namespace.
	ready := filepath.Join(base, "start-paper")
	console := filepath.Join(base, "console")
	if err := unix.Mkfifo(console, 0600); err != nil {
		t.Fatal(err)
	}
	consoleFile, err := os.OpenFile(console, os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer consoleFile.Close()
	log := filepath.Join(base, "paper.log")
	script := filepath.Join(base, "paper-start.sh")
	write(script, []byte(`#!/bin/bash
set -eu
while [[ ! -e "$1" ]]; do sleep 0.1; done
shift
exec /usr/bin/nsenter --target "$1" --mount -- /bin/bash -c 'cd "$1"; shift; exec "$@"' bash "$2" /usr/bin/java -XX:ActiveProcessorCount=2 -Xms512M -Xmx1G "-Dfiesta.worldTier.controlDirectory=$3" -Dfiesta.worldTier.accessTrackingEnabled=true -jar "$4" nogui < "$5"
`))
	unit := strings.TrimSuffix(cfg.PaperService, ".service")
	run := func(name string, args ...string) error {
		t.Helper()
		out, err := exec.Command(name, args...).CombinedOutput()
		if err != nil {
			return fmt.Errorf("%s: %w: %s", name, err, out)
		}
		return nil
	}
	err = run("systemd-run", "--quiet", "--unit="+unit, "--property=Type=exec",
		"--property=StandardOutput=append:"+log, "--property=StandardError=append:"+log,
		"/bin/bash", script, ready, fmt.Sprint(os.Getpid()), server, cfg.ControlDirectory, jar, console)
	if err != nil {
		t.Fatal(err)
	}
	stopPaper := func() error {
		state, err := exec.Command("systemctl", "show", "--property=ActiveState", "--value", cfg.PaperService).Output()
		if err != nil {
			return err
		}
		if strings.TrimSpace(string(state)) == "inactive" {
			return nil
		}
		if _, err := fmt.Fprintln(consoleFile, "stop"); err != nil {
			return err
		}
		for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); {
			state, err := exec.Command("systemctl", "show", "--property=ActiveState", "--value", cfg.PaperService).Output()
			if err == nil && strings.TrimSpace(string(state)) == "inactive" {
				return nil
			}
			time.Sleep(200 * time.Millisecond)
		}
		return fmt.Errorf("disposable Paper did not stop gracefully")
	}
	defer func() {
		_ = run("systemctl", "stop", cfg.PaperService)
		_ = run("systemctl", "reset-failed", cfg.PaperService)
	}()
	ref := exec.Command("/usr/bin/python3", "-c", `import dbus,sys
bus=dbus.SystemBus(private=True)
manager=dbus.Interface(bus.get_object("org.freedesktop.systemd1","/org/freedesktop/systemd1"),"org.freedesktop.systemd1.Manager")
manager.RefUnit(sys.argv[1])
print("ready",flush=True)
sys.stdin.read()
`, cfg.PaperService)
	refIn, err := ref.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	refOut, err := ref.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	ref.Stderr = os.Stderr
	if err := ref.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = refIn.Close(); _ = ref.Wait() }()
	if line, err := bufio.NewReader(refOut).ReadString('\n'); err != nil || line != "ready\n" {
		t.Fatalf("retain disposable unit: %v", err)
	}
	if err := run("systemctl", "stop", cfg.PaperService); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	// Exercise the real stopped-service and writer locks in both directions.
	owner, err := startup.AcquireOwner(filepath.Join(cfg.StateDirectory, "owner.lock"))
	if err != nil {
		t.Fatal(err)
	}
	lock, err := chunkylock.Open(cfg.ChunkyLock)
	if err != nil {
		t.Fatal(err)
	}
	layout := startup.Layout{State: cfg.StateDirectory, Visible: cfg.Visible, Backing: cfg.Backing}
	for _, step := range []struct {
		roots map[string]string
		undo  bool
	}{{cfg.Visible, false}, {cfg.Backing, true}, {cfg.Visible, false}} {
		guard := &transfer.OfflinePaperGuard{Owner: owner, ControlDirectory: cfg.ControlDirectory,
			Roots: step.roots, Chunky: lock, Service: cfg.PaperService}
		if err := startup.RelocateLayout(ctx, owner, guard, layout, step.undo); err != nil {
			t.Fatalf("offline layout rollback=%t: %v", step.undo, err)
		}
	}
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := index.OpenWithOptions(filepath.Join(cfg.StateDirectory, "region-index.db"), index.Options{Tier2LimitBytes: cfg.Tier2LimitBytes})
	if err != nil {
		t.Fatal(err)
	}
	indexed, err := bundle.ScanRegion(ctx, cfg.Backing["overworld"], key)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.InsertLocalBundle(key, indexed, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	cleanRemote := false
	if remoteStore != nil {
		t.Cleanup(func() {
			if !cleanRemote {
				t.Error("synthetic remote object retained for recovery review")
				return
			}
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
			defer cancel()
			if err := remoteStore.RemoveVerified(cleanupCtx, key, index.BundleManifestHash(indexed)); err != nil {
				t.Errorf("remove verified synthetic remote object: %v", err)
			}
		})
	}
	r, err := Start(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	safeToRemove = false
	defer func() {
		if err := stopPaper(); err != nil {
			t.Error(err)
			_ = run("systemctl", "stop", cfg.PaperService)
		}
		if err := r.Close(); err != nil {
			t.Error(err)
		} else {
			safeToRemove = true
		}
		if t.Failed() {
			b, _ := os.ReadFile(log)
			if len(b) > 5000 {
				b = b[len(b)-5000:]
			}
			t.Logf("Paper log tail %s", b)
		}
	}()
	write(ready, nil)
	if err := run("systemctl", "start", cfg.PaperService); err != nil {
		t.Fatal(err)
	}
	socket := filepath.Join(cfg.ControlDirectory, "control.sock")
	waitReady := func(starts int) {
		t.Helper()
		for {
			b, _ := os.ReadFile(log)
			if bytes.Count(b, []byte("Done (")) >= starts {
				if _, err := os.Stat(socket); err == nil {
					return
				}
			}
			if err := exec.Command("systemctl", "is-active", "--quiet", cfg.PaperService).Run(); err != nil {
				t.Fatal("disposable Paper stopped before ready")
			}
			select {
			case <-ctx.Done():
				t.Fatal("disposable Paper did not become ready")
			case <-time.After(200 * time.Millisecond):
			}
		}
	}
	assertSocketRemoved := func() {
		t.Helper()
		if _, err := os.Lstat(socket); !os.IsNotExist(err) {
			t.Fatalf("control socket remains after Paper stopped: %v", err)
		}
	}
	waitReady(1)
	// A region created after startup must be indexed under the live guards and
	// remain ineligible for a move until it has been idle for four hours.
	newKey := index.Key{Dimension: "overworld", RegionX: 304, RegionZ: 304}
	write(filepath.Join(cfg.Backing["overworld"], "region", "r.304.304.mca"), make([]byte, 8192))
	paths, err := bundle.RegionPaths(cfg.Backing["overworld"], newKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := observeRegion(ctx, r.index, cfg.Backing["overworld"], newKey, paths, r.writerGuard("overworld")); err != nil {
		t.Fatalf("index new region under live guards: %v", err)
	}
	if _, err := r.Pilot(ctx, newKey); !errors.Is(err, ErrPilotDeferred) {
		t.Fatalf("new region bypassed the idle threshold: %v", err)
	}
	if _, err := r.Pilot(ctx, key); err == nil {
		t.Fatal("production idle threshold accepted a fresh region")
	}
	time.Sleep(1500 * time.Millisecond)
	// Only this package-private test call shortens the four-hour production gate.
	chunkyLease, err := r.chunky.TryAcquire()
	if err != nil {
		t.Fatal(err)
	}
	_, busyErr := r.pilotRegion(ctx, key, time.Second)
	if err := chunkyLease.Close(); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(busyErr, ErrPilotDeferred) {
		t.Fatalf("busy Chunky did not defer before staging: %v", busyErr)
	}
	if _, err := os.Stat(filepath.Join(cfg.Backing["overworld"], "region", regionName)); err != nil {
		t.Fatalf("busy Chunky changed the source: %v", err)
	}
	reservations, err := r.index.Reservations(index.USA)
	if err != nil || len(reservations) != 0 {
		t.Fatalf("busy Chunky staged a reservation: %v %v", reservations, err)
	}
	event, err := automaticStep(ctx, 1,
		func(context.Context, uint64) (Plan, error) {
			return Plan{RemoteMeasured: true, Candidates: []Candidate{{Key: key, Bytes: int64(len(terrain))}}}, nil
		}, func(ctx context.Context, selected index.Key) (transfer.Result, error) {
			return r.pilotRegion(ctx, selected, time.Second)
		}, index.Key{})
	if err != nil || event.State != "moved" {
		t.Fatalf("guarded automatic step %+v: %v", event, err)
	}
	for name := range files {
		if _, err := os.Stat(filepath.Join(cfg.Backing["overworld"], name)); !os.IsNotExist(err) {
			t.Fatalf("source still present after pilot: %v", err)
		}
	}
	startRecall := time.Now()
	data, err := os.ReadFile(filepath.Join(cfg.Visible["overworld"], "region", regionName))
	if err != nil || !bytes.Equal(data, terrain) {
		t.Fatalf("cold read: %v", err)
	}
	t.Logf("full runtime SFTP/FUSE recall: %s", time.Since(startRecall))
	for name, want := range files {
		got, err := os.ReadFile(filepath.Join(cfg.Backing["overworld"], name))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("restored bundle member differs: %v", err)
		}
	}
	row, err := r.index.Get(key)
	if err != nil || row.Tier != index.India || row.State != index.Active || row.RemoteReady {
		t.Fatalf("recalled state %+v: %v", row, err)
	}
	cleanRemote = true
	if cfg.AllowRetirement {
		// Only the disposable fixture uses a shorter idle interval.
		if delay := time.Until(row.LastAccessed.Add(1500 * time.Millisecond)); delay > 0 {
			time.Sleep(delay)
		}
		retired, err := r.retireRegion(ctx, key, time.Second)
		if err != nil || retired <= 0 {
			t.Fatalf("guarded retirement: %d bytes, %v", retired, err)
		}
		if _, err := r.index.GetRetirement(key); !errors.Is(err, index.ErrNotFound) {
			t.Fatalf("retirement record remains: %v", err)
		}
		if _, err := remoteStore.Verify(ctx, key, row.SHA256); !errors.Is(err, objectstore.ErrObjectAbsent) {
			t.Fatalf("retired remote object remains: %v", err)
		}
	}
	if err := r.Close(); err == nil {
		t.Fatal("runtime closed while Paper was active")
	}
	if err := stopPaper(); err != nil {
		t.Fatal(err)
	}
	assertSocketRemoved()
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	r, err = Start(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := run("systemctl", "start", cfg.PaperService); err != nil {
		t.Fatal(err)
	}
	waitReady(2)
	if err := stopPaper(); err != nil {
		t.Fatal(err)
	}
	assertSocketRemoved()
}
