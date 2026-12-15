//go:build linux

package transfer

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/catalog"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/chunkylock"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/localspace"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/procscan"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/recall"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/regionfs"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/sftpstore"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/sftptransport"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/testutil"
)

func TestParsePaperAccess(t *testing.T) {
	for _, line := range []string{"HELD", "ERR access", "ACCESS -1 100", "ACCESS 10 0", "ACCESS 10 invalid", "ACCESS 10 100 extra", "ACCESS 999999999999999999999 100"} {
		if _, _, err := parsePaperAccess(line); err == nil {
			t.Errorf("accepted %q", line)
		}
	}
	last, started, err := parsePaperAccess("ACCESS 0 1234567890000")
	if err != nil || !last.IsZero() || started.UnixMilli() != 1234567890000 {
		t.Fatalf("unknown access = %v, %v, %v", last, started, err)
	}
	last, _, err = parsePaperAccess("ACCESS 1234567890123 1234567890000")
	if err != nil || last.UnixMilli() != 1234567890123 {
		t.Fatalf("access = %v, %v", last, err)
	}
}

func TestPaperStartupGateRejectsUnsafeFiles(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "control.lock")
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	held, err := lockPaperStartup(context.Background(), dir)
	if err != nil {
		t.Fatal(err)
	}
	if second, err := lockPaperStartup(context.Background(), dir); err == nil {
		second.Close()
		t.Fatal("second startup gate acquired")
	}
	if err := held.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0644); err != nil {
		t.Fatal(err)
	}
	if held, err := lockPaperStartup(context.Background(), dir); err == nil {
		held.Close()
		t.Fatal("public startup lock accepted")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(dir, "other"), path); err != nil {
		t.Fatal(err)
	}
	if held, err := lockPaperStartup(context.Background(), dir); err == nil {
		held.Close()
		t.Fatal("symlink startup lock accepted")
	}
}

func TestPaperGuardDisposable(t *testing.T) {
	jar := os.Getenv("FIESTA_TEST_PAPER_JAR")
	if jar == "" || os.Getenv("FIESTA_TEST_FUSE") != "1" {
		t.Skip("requires a disposable Paper bundler and FUSE")
	}
	if !filepath.IsAbs(jar) {
		t.Fatal("Paper jar must be absolute")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	localRoot := os.Getenv("FIESTA_TEST_LOCAL_ROOT")
	base, err := os.MkdirTemp(localRoot, "ft-paper-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(base) })
	control := filepath.Join(base, "ctl")
	serverDir := filepath.Join(base, "server")
	visible := filepath.Join(serverDir, "world")
	backing := filepath.Join(base, "backing")
	for _, dir := range []string{control, serverDir, backing} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(control, "control.lock"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	for name, contents := range map[string]string{
		"eula.txt":          "eula=true\n",
		"server.properties": fmt.Sprintf("server-ip=127.0.0.1\nserver-port=%d\nonline-mode=false\nlevel-name=world\nview-distance=3\nsimulation-distance=3\nenable-query=false\nenable-rcon=false\n", port),
	} {
		if err := os.WriteFile(filepath.Join(serverDir, name), []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
	}
	var coldKey index.Key
	coldPlugin := os.Getenv("FIESTA_TEST_COLD_PLUGIN")
	if coldPlugin != "" {
		if os.Getenv("FIESTA_TEST_NODE_MODULES") == "" {
			t.Fatal("cold client test requires FIESTA_TEST_NODE_MODULES")
		}
		seedDisposableWorld(t, jar, serverDir, coldPlugin, base)
		coldKey = index.Key{Dimension: "overworld", RegionX: 10, RegionZ: 10}
		for _, component := range []string{"region", "entities", "poi"} {
			source, target := filepath.Join(visible, component), filepath.Join(backing, component)
			if err := os.MkdirAll(target, 0700); err != nil {
				t.Fatal(err)
			}
			entries, err := os.ReadDir(source)
			if os.IsNotExist(err) && component != "region" {
				continue
			}
			if err != nil {
				t.Fatal(err)
			}
			for _, entry := range entries {
				if !entry.Type().IsRegular() {
					t.Fatalf("unexpected seeded file %s", entry.Name())
				}
				if err := os.Rename(filepath.Join(source, entry.Name()), filepath.Join(target, entry.Name())); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	// A second, untouched region exercises the full move and FUSE recall path.
	keyToMove := index.Key{Dimension: "overworld", RegionX: 202, RegionZ: 202}
	terrain := make([]byte, 3*4096)
	terrain[2], terrain[3] = 2, 1
	binary.BigEndian.PutUint32(terrain[8192:8196], 1)
	terrain[8196] = 0x82
	files := map[string][]byte{
		"region/r.202.202.mca":   terrain,
		"region/c.6464.6464.mcc": []byte("oversized chunk fixture"),
		"entities/r.202.202.mca": make([]byte, 8192),
		"poi/r.202.202.mca":      make([]byte, 8192),
	}
	for name, data := range files {
		path := filepath.Join(backing, name)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	db, err := index.Open(filepath.Join(base, "index.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	manifest, err := bundle.ScanRegion(context.Background(), backing, keyToMove)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.InsertLocalBundle(keyToMove, manifest, time.Now().Add(-5*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if coldPlugin != "" {
		coldManifest, err := bundle.ScanRegion(context.Background(), backing, coldKey)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.InsertLocalBundle(coldKey, coldManifest, time.Now().Add(-5*time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.ConfigureQuota(index.USA, index.Tier2HardLimit, index.Tier2HighWater, 0); err != nil {
		t.Fatal(err)
	}
	var store interface {
		Tier2Store
		recall.Fetcher
	}
	var tier2 Tier2Store
	var config sftptransport.Config
	var account string
	if os.Getenv("FIESTA_TEST_QUOTA_SFTP") == "1" {
		config = sftptransport.Config{
			Address: os.Getenv("FIESTA_TEST_SFTP_ADDRESS"), Username: os.Getenv("FIESTA_TEST_SFTP_USER"),
			IdentityFile: os.Getenv("FIESTA_TEST_SFTP_IDENTITY"), HostKeySHA256: os.Getenv("FIESTA_TEST_SFTP_FINGERPRINT"),
			Root: os.Getenv("FIESTA_TEST_SFTP_ROOT"), ConnectTimeout: 5 * time.Second,
		}
		account = os.Getenv("FIESTA_TEST_SFTP_ACCOUNT")
		host, _, err := net.SplitHostPort(config.Address)
		if err != nil || host != "127.0.0.1" || !strings.HasPrefix(account, "/tmp/fiesta-tier-e2e.") || config.Root != filepath.Join(account, "regions") {
			t.Fatal("SFTP test requires a disposable loopback account and region root")
		}
		remote, err := sftpstore.New(config, account)
		if err != nil {
			t.Fatal(err)
		}
		store, tier2 = remote, remote
	} else {
		local, err := objectstore.New(filepath.Join(base, "tier2"))
		if err != nil {
			t.Fatal(err)
		}
		store = local
		config = testutil.QuotaServer(t, "/srv/fiesta", index.Tier2HardLimit)
		account = "/srv/fiesta"
		tier2 = &fixtureStore{Store: local, config: config}
	}
	stage := filepath.Join(base, "stage")
	if err := os.Mkdir(stage, 0700); err != nil {
		t.Fatal(err)
	}
	minFree := uint64(1)
	if os.Getenv("FIESTA_TEST_QUOTA_SFTP") == "1" {
		minFree = 15 << 30
	}
	ledger, err := localspace.Open(filepath.Join(base, "space.db"), minFree)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ledger.Close() })
	fetcher := &switchingFetcher{source: store}
	restorer := &recall.Restorer{Index: db, Source: fetcher, Ledger: ledger, StagingRoot: stage,
		Roots: map[string]string{"overworld": backing}}
	roots := make(map[string]*regionfs.Root)
	for _, component := range []string{"region", "entities", "poi"} {
		v, b := filepath.Join(visible, component), filepath.Join(backing, component)
		for _, dir := range []string{v, b} {
			if err := os.MkdirAll(dir, 0700); err != nil {
				t.Fatal(err)
			}
		}
		if component == "region" {
			if err := os.WriteFile(filepath.Join(b, "r.200.200.mca"), make([]byte, 8192), 0600); err != nil {
				t.Fatal(err)
			}
		}
		componentCatalog, err := catalog.New(db, restorer, "overworld", component)
		if err != nil {
			t.Fatal(err)
		}
		root, err := regionfs.NewRoot(b, componentCatalog)
		if err != nil {
			t.Fatal(err)
		}
		mount, err := regionfs.Mount(v, root)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := mount.Unmount(); err != nil {
				t.Error(err)
			}
		})
		roots[component] = root
	}
	logPath := filepath.Join(base, "paper.log")
	log, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	args := []string{"-XX:ActiveProcessorCount=2", "-Xms512M", "-Xmx1G",
		"-Dfiesta.worldTier.controlDirectory=" + control, "-Dfiesta.worldTier.accessTrackingEnabled=true"}
	if coldPlugin != "" {
		args = append(args, "-Dfiesta.test.mode=cold", "-Dfiesta.test.chunkX=320", "-Dfiesta.test.chunkZ=320",
			"-Dfiesta.test.keepAliveSeconds=120", "-Dfiesta.test.result="+filepath.Join(base, "cold-result"))
	}
	cmd := exec.Command("java", append(args, "-jar", jar, "nogui")...)
	cmd.Dir, cmd.Stdout, cmd.Stderr = serverDir, log, log
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	t.Cleanup(func() {
		_, _ = fmt.Fprintln(stdin, "stop")
		_ = stdin.Close()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Paper exit: %v", err)
			}
		case <-time.After(20 * time.Second):
			_ = cmd.Process.Kill()
			<-done
			t.Error("Paper did not stop")
		}
		_ = log.Close()
		if t.Failed() {
			b, _ := os.ReadFile(logPath)
			if len(b) > 6000 {
				b = b[len(b)-6000:]
			}
			t.Logf("Paper log tail: %s", b)
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Second)
	defer cancel()
	for {
		b, _ := os.ReadFile(logPath)
		if strings.Contains(string(b), "Done (") {
			if _, err := os.Stat(filepath.Join(control, "control.sock")); err == nil {
				break
			}
		}
		select {
		case err := <-done:
			done <- err
			t.Fatalf("Paper stopped before ready: %v", err)
		case <-ctx.Done():
			t.Fatal("Paper did not become ready")
		case <-time.After(200 * time.Millisecond):
		}
	}
	guard := &PaperGuard{ControlDirectory: control, Dimension: "overworld",
		VisibleRoot: visible, BackingRoot: backing, Roots: roots}
	key := index.Key{Dimension: "overworld", RegionX: 200, RegionZ: 200}
	path := filepath.Join(backing, "region", "r.200.200.mca")
	open, err := os.Open(filepath.Join(visible, "region", "r.200.200.mca"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = open.Close() })
	permit, err := guard.Acquire(ctx, key, []string{path})
	if err != nil {
		open.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = permit.Close() })
	evidence, err := permit.Snapshot(ctx)
	if err != nil || !evidence.ProximityBarrierHeld || !evidence.EvictionGateHeld || len(evidence.OpenFDPaths) != 1 {
		t.Fatalf("held evidence: %+v, %v", evidence, err)
	}
	if !evidence.AccessVerified || evidence.TrackingStartedAt.IsZero() || evidence.TrackingStartedAt.After(time.Now()) {
		t.Fatalf("missing Paper access evidence: %+v", evidence)
	}
	if client := os.Getenv("FIESTA_TEST_ADMISSION_CLIENT"); client != "" {
		result := filepath.Join(base, "admission-held")
		probe := exec.CommandContext(ctx, "node", client, result, "HELD")
		probe.Env = append(os.Environ(), "FIESTA_TEST_PORT="+strconv.Itoa(port))
		if output, err := probe.CombinedOutput(); err != nil {
			t.Fatalf("admission probe while held: %v, %s", err, output)
		}
	}
	// A second process must fail before opening any world data while the
	// mover holds the startup gate.
	second := filepath.Join(base, "second")
	if err := os.Mkdir(second, 0700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"eula.txt", "server.properties"} {
		data, err := os.ReadFile(filepath.Join(serverDir, name))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(second, name), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	start := exec.CommandContext(ctx, "java", "-XX:ActiveProcessorCount=2", "-Xmx512M",
		"-Dfiesta.worldTier.controlDirectory="+control, "-jar", jar, "nogui")
	start.Dir = second
	output, _ := start.CombinedOutput()
	if !strings.Contains(string(output), "Tier mover holds the startup gate") {
		t.Fatalf("replacement Paper did not reject startup: %s", output)
	}
	if _, err := os.Stat(filepath.Join(second, "world", "level.dat")); !os.IsNotExist(err) {
		t.Fatalf("replacement Paper opened world data: %v", err)
	}
	if err := open.Close(); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(5 * time.Second); ; {
		evidence, err = permit.Snapshot(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(evidence.OpenFDPaths) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("FUSE handle did not close: %v", evidence.OpenFDPaths)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err := permit.Close(); err != nil {
		t.Fatal(err)
	}

	// Disconnect without RELEASE while the mover still holds the gate. Paper
	// must retain its admission lease until the gate becomes available.
	gate, err := lockPaperStartup(ctx, control)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", filepath.Join(control, "control.sock"))
	if err != nil {
		gate.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(); _ = gate.Close() })
	reader := bufio.NewReader(conn)
	_, _ = fmt.Fprintln(conn, "ACQUIRE overworld 201 201")
	line, err := reader.ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	parts := strings.Fields(line)
	if len(parts) != 3 || parts[0] != "OK" || parts[1] != strconv.Itoa(cmd.Process.Pid) {
		t.Fatalf("raw acquire: %q", line)
	}
	decoded, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || string(decoded) != visible {
		t.Fatalf("root: %s, %v", decoded, err)
	}
	conn.Close()
	for deadline := time.Now().Add(5 * time.Second); ; {
		b, _ := os.ReadFile(logPath)
		if strings.Contains(string(b), "Tier control disconnected without release") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("orphan was not recorded")
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err := gate.Close(); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(8 * time.Second); ; {
		short, cancel := context.WithTimeout(ctx, 2*time.Second)
		next, err := guard.Acquire(short, key, []string{path})
		cancel()
		if err == nil {
			if err := next.Close(); err != nil {
				t.Fatal(err)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("orphan did not recover: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}

	// The default uses a simulated quota and local objects. The opt-in SFTP
	// fixture uses a real loopback SSH server and an isolated Btrfs quota.
	lockPath := filepath.Join(base, "chunky.lock")
	if err := os.WriteFile(lockPath, nil, 0600); err != nil {
		t.Fatal(err)
	}
	chunky, err := chunkylock.Open(lockPath)
	if err != nil {
		t.Fatal(err)
	}
	var mounts []procscan.Mount
	for _, component := range []string{"region", "entities", "poi"} {
		mounts = append(mounts, procscan.Mount{Visible: filepath.Join(visible, component), Backing: filepath.Join(backing, component)})
	}
	stack := &RemoteQuotaGuard{Transport: config, AccountRoot: account,
		Base: &ChunkyGuard{Lock: chunky, Base: &DescriptorGuard{Base: guard, Mounts: mounts}}}
	if err := db.ReconcileExternalUsage(index.USA, 0, time.Now()); err != nil {
		t.Fatal(err)
	}
	// A short test-only TTL still requires continuous Paper tracking.
	time.Sleep(1200 * time.Millisecond)
	mover := &Mover{Index: db, Tier2: tier2, Guard: stack,
		Source: FilesystemSourceRemover{}, IdleTTL: time.Second}
	result, err := mover.Move(ctx, backing, keyToMove)
	if err != nil || result.State != index.Warm {
		t.Fatalf("move under Paper guard: %+v, %v", result, err)
	}
	for name := range files {
		if _, err := os.Stat(filepath.Join(backing, name)); !os.IsNotExist(err) {
			t.Fatalf("source %s still present: %v", name, err)
		}
	}
	if err := catalogPrepare(ctx, db, restorer); err != nil {
		t.Fatal(err)
	}
	if os.Getenv("FIESTA_TEST_QUOTA_SFTP") == "1" {
		checkSFTPOutage(t, ctx, config, account, fetcher, db, keyToMove, visible, backing)
	}
	startRecall := time.Now()
	data, err := os.ReadFile(filepath.Join(visible, "region", "r.202.202.mca"))
	if err != nil || !bytes.Equal(data, terrain) {
		t.Fatalf("FUSE cold read failed: %v", err)
	}
	t.Logf("isolated FUSE cold read and full bundle recall: %s", time.Since(startRecall))
	for name, want := range files {
		got, err := os.ReadFile(filepath.Join(backing, name))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("restored %s differs: %v", name, err)
		}
	}
	state, err := db.Get(keyToMove)
	if err != nil || state.Tier != index.India || state.State != index.Active || state.RemoteReady {
		t.Fatalf("recalled state: %+v, %v", state, err)
	}
	if coldPlugin != "" {
		if err := db.ReconcileExternalUsage(index.USA, 0, time.Now()); err != nil {
			t.Fatal(err)
		}
		result, err := mover.Move(ctx, backing, coldKey)
		if err != nil || result.State != index.Warm {
			t.Fatalf("move seeded player target: %+v, %v", result, err)
		}
		checkColdClient(t, ctx, base, db, coldKey, port)
	}
}

type switchingFetcher struct {
	mu     sync.RWMutex
	source recall.Fetcher
}

func (f *switchingFetcher) Fetch(ctx context.Context, key index.Key, root, expected string, ledger *localspace.Ledger) (objectstore.Prepared, error) {
	f.mu.RLock()
	source := f.source
	f.mu.RUnlock()
	return source.Fetch(ctx, key, root, expected, ledger)
}

func (f *switchingFetcher) swap(source recall.Fetcher) recall.Fetcher {
	f.mu.Lock()
	defer f.mu.Unlock()
	previous := f.source
	f.source = source
	return previous
}

func checkSFTPOutage(t *testing.T, ctx context.Context, config sftptransport.Config, account string, fetcher *switchingFetcher,
	db *index.Store, key index.Key, visible, backing string) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			_ = conn.Close()
		}
	}()
	config.Address = listener.Addr().String()
	offline, err := sftpstore.New(config, account)
	if err != nil {
		t.Fatal(err)
	}
	available := fetcher.swap(offline)
	defer fetcher.swap(available)
	path := filepath.Join(visible, "region", fmt.Sprintf("r.%d.%d.mca", key.RegionX, key.RegionZ))
	if _, err := os.ReadFile(path); err == nil {
		t.Fatal("unavailable SFTP unexpectedly returned a region")
	}
	state, err := db.Get(key)
	if err != nil || state.Tier != index.USA || state.State != index.Warm || !state.RemoteReady {
		t.Fatalf("outage lost the remote marker: %+v, %v", state, err)
	}
	if _, err := os.Stat(filepath.Join(backing, "region", filepath.Base(path))); !os.IsNotExist(err) {
		t.Fatalf("outage created a local replacement: %v", err)
	}
	fetcher.swap(available)
	// Concurrent opens must converge on one complete recall.
	var wg sync.WaitGroup
	errs := make(chan error, 6)
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := os.ReadFile(path)
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("SFTP recovery after outage: %v", err)
		}
	}
	if err := ctx.Err(); err != nil {
		t.Fatal(err)
	}
	t.Log("SFTP outage preserved the remote marker and concurrent recall recovered")
}

func seedDisposableWorld(t *testing.T, jar, serverDir, plugin, base string) {
	t.Helper()
	data, err := os.ReadFile(plugin)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(serverDir, "plugins"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(serverDir, "plugins", "FiestaTierE2E.jar"), data, 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "java", "-XX:ActiveProcessorCount=2", "-Xms512M", "-Xmx1G",
		"-Dfiesta.test.mode=seed", "-Dfiesta.test.chunkX=320", "-Dfiesta.test.chunkZ=320",
		"-Dfiesta.test.result="+filepath.Join(base, "seed-result"), "-jar", jar, "nogui")
	cmd.Dir = serverDir
	log, err := os.Create(filepath.Join(base, "seed.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	cmd.Stdout, cmd.Stderr = log, log
	if err := cmd.Run(); err != nil {
		t.Fatal("disposable seed server failed:", err)
	}
	result, err := os.ReadFile(filepath.Join(base, "seed-result"))
	if err != nil || !strings.Contains(string(result), "SEEDED:") {
		t.Fatalf("disposable seed failed: %s, %v", result, err)
	}
}

func checkColdClient(t *testing.T, ctx context.Context, base string, db *index.Store, key index.Key, port int) {
	t.Helper()
	probe := exec.CommandContext(ctx, "node", "../../tests/cold-client.js", base)
	probe.Env = append(os.Environ(), "FIESTA_TEST_PORT="+strconv.Itoa(port))
	log, err := os.Create(filepath.Join(base, "cold-client.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	probe.Stdout, probe.Stderr = log, log
	if err := probe.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- probe.Wait() }()
	finished := false
	defer func() {
		if !finished {
			_ = probe.Process.Kill()
			<-done
		}
	}()
	received := filepath.Join(base, "client-received")
	for {
		if _, err := os.Stat(received); err == nil {
			break
		}
		select {
		case err := <-done:
			finished = true
			output, _ := os.ReadFile(filepath.Join(base, "cold-client.log"))
			t.Fatalf("cold client exited before target chunk: %v, %s", err, output)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
	for {
		result, _ := os.ReadFile(filepath.Join(base, "cold-result"))
		if strings.Contains(string(result), "COLD_CLIENT_CHUNK_READY:") {
			t.Logf("Paper teleport and block verification: %s", strings.TrimSpace(string(result)))
			break
		}
		if strings.Contains(string(result), "FAILED") || strings.Contains(string(result), "CHECK_FAILED") || strings.Contains(string(result), "TIMEOUT") {
			t.Fatalf("cold Paper verification failed: %s", result)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
	data, err := os.ReadFile(received)
	if err != nil {
		t.Fatal(err)
	}
	var timing struct {
		ClientElapsedMS int64 `json:"clientElapsedMs"`
		LoginToChunkMS  int64 `json:"loginToChunkMs"`
	}
	if err := json.Unmarshal(data, &timing); err != nil || timing.LoginToChunkMS <= 0 {
		t.Fatalf("invalid client timing: %s, %v", data, err)
	}
	t.Logf("loopback client received target chunk %d ms after start, %d ms after login", timing.ClientElapsedMS, timing.LoginToChunkMS)
	state, err := db.Get(key)
	if err != nil || state.Tier != index.India || state.State != index.Active || state.RemoteReady {
		t.Fatalf("client recall state: %+v, %v", state, err)
	}
	if err := os.WriteFile(filepath.Join(base, "client-release"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		finished = true
		if err != nil {
			t.Fatalf("cold client failed: %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func catalogPrepare(ctx context.Context, db *index.Store, restorer *recall.Restorer) error {
	for _, component := range []string{"region", "entities", "poi"} {
		c, err := catalog.New(db, restorer, "overworld", component)
		if err != nil {
			return err
		}
		if err := c.PrepareMount(ctx); err != nil {
			return err
		}
	}
	return nil
}
