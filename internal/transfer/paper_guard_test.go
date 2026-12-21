//go:build linux

package transfer

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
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
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/catalog"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/chunkylock"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/localspace"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/procscan"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/quota"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/recall"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/regionfs"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/sftpstore"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/sftptransport"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/testutil"
	"golang.org/x/sys/unix"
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
	dedicatedConfig := os.Getenv("FIESTA_TEST_DEDICATED_VOLUME_CONFIG")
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
	t.Cleanup(func() {
		if dedicatedConfig != "" && t.Failed() {
			t.Logf("retaining failed disposable test files at %s", base)
			return
		}
		_ = os.RemoveAll(base)
	})
	control := filepath.Join(base, "ctl")
	serverDir := filepath.Join(base, "server")
	if serverRoot := os.Getenv("FIESTA_TEST_SERVER_ROOT"); serverRoot != "" {
		if !filepath.IsAbs(serverRoot) {
			t.Fatal("disposable server root must be absolute")
		}
		serverDir, err = os.MkdirTemp(serverRoot, "ft-paper-server-")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if dedicatedConfig != "" && t.Failed() {
				t.Logf("retaining failed disposable server at %s", serverDir)
				return
			}
			_ = os.RemoveAll(serverDir)
		})
	}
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
	keyToMove := index.Key{Dimension: "overworld", RegionX: 202, RegionZ: 202}
	if dedicatedConfig != "" {
		if coldPlugin == "" || os.Getenv("FIESTA_TEST_QUOTA_SFTP") == "1" {
			t.Fatal("dedicated volume test requires a cold client and no loopback SFTP fixture")
		}
		// Keep synthetic objects away from normal world coordinates and each other.
		x := int64(10000) + time.Now().UnixNano()%20000
		keyToMove = index.Key{Dimension: "overworld", RegionX: x, RegionZ: -x}
	}
	if coldPlugin != "" {
		if os.Getenv("FIESTA_TEST_NODE_MODULES") == "" {
			t.Fatal("cold client test requires FIESTA_TEST_NODE_MODULES")
		}
		coldKey = index.Key{Dimension: "overworld", RegionX: 10, RegionZ: 10}
		if dedicatedConfig != "" {
			coldKey = index.Key{Dimension: "overworld", RegionX: keyToMove.RegionX + 8, RegionZ: keyToMove.RegionZ}
		}
		seedDisposableWorld(t, jar, serverDir, coldPlugin, base, coldKey.RegionX*32, coldKey.RegionZ*32)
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
				if err := moveSeedFile(filepath.Join(source, entry.Name()), filepath.Join(target, entry.Name())); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	// A second, untouched region exercises the full move and FUSE recall path.
	terrain := make([]byte, 3*4096)
	terrain[2], terrain[3] = 2, 1
	binary.BigEndian.PutUint32(terrain[8192:8196], 1)
	terrain[8196] = 0x82
	regionName := fmt.Sprintf("r.%d.%d.mca", keyToMove.RegionX, keyToMove.RegionZ)
	// The fixture's external chunk is the first chunk in the region.
	chunkName := fmt.Sprintf("c.%d.%d.mcc", keyToMove.RegionX*32, keyToMove.RegionZ*32)
	files := map[string][]byte{
		"region/" + regionName:   terrain,
		"region/" + chunkName:    []byte("oversized chunk fixture"),
		"entities/" + regionName: make([]byte, 8192),
		"poi/" + regionName:      make([]byte, 8192),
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
	var config sftptransport.Config
	var account string
	limit := index.Tier2HardLimit
	if dedicatedConfig != "" {
		config, account, limit = dedicatedVolumeTestConfig(t, dedicatedConfig)
	}
	limits, err := index.Tier2LimitsFor(limit)
	if err != nil {
		t.Fatal(err)
	}
	db, err := index.OpenWithOptions(filepath.Join(base, "index.db"), index.Options{Tier2LimitBytes: limit})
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
	if err := db.ConfigureQuota(index.USA, limits.Hard, limits.High, 0); err != nil {
		t.Fatal(err)
	}
	var store interface {
		Tier2Store
		recall.Fetcher
	}
	var tier2 Tier2Store
	var dedicatedObjects []fixtureObject
	fixtureRoot := filepath.Join(base, "fixture-copy")
	if dedicatedConfig != "" {
		remote, err := sftpstore.NewWithLimit(config, account, limit)
		if err != nil {
			t.Fatal(err)
		}
		for _, key := range []index.Key{keyToMove, coldKey} {
			_, err := remote.Verify(context.Background(), key, strings.Repeat("a", 64))
			if !errors.Is(err, objectstore.ErrObjectAbsent) {
				t.Fatalf("synthetic region is not confirmed absent: %v", err)
			}
		}
		store, tier2 = remote, remote
		t.Cleanup(func() {
			for _, object := range dedicatedObjects {
				removeDedicatedFixture(t, remote, fixtureRoot, object)
			}
		})
	} else if os.Getenv("FIESTA_TEST_QUOTA_SFTP") == "1" {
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
	if dedicatedConfig != "" || os.Getenv("FIESTA_TEST_QUOTA_SFTP") == "1" {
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
		componentCatalog, err := catalog.New(db, &loggedRestorer{t: t, restorer: restorer}, "overworld", component)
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
		args = append(args, "-Dfiesta.test.mode=cold", fmt.Sprintf("-Dfiesta.test.chunkX=%d", coldKey.RegionX*32),
			fmt.Sprintf("-Dfiesta.test.chunkZ=%d", coldKey.RegionZ*32),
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
	testTimeout := 200 * time.Second
	if dedicatedConfig != "" {
		testTimeout = 10 * time.Minute
	}
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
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
	stack := &RemoteQuotaGuard{Transport: config, AccountRoot: account, Tier2LimitBytes: limit,
		Base: &ChunkyGuard{Lock: chunky, Base: &DescriptorGuard{Base: guard, Mounts: mounts}}}
	if err := db.ReconcileExternalUsage(index.USA, 0, time.Now()); err != nil {
		t.Fatal(err)
	}
	// A short test-only TTL still requires continuous Paper tracking.
	time.Sleep(1200 * time.Millisecond)
	mover := &Mover{Index: db, Tier2: tier2, Guard: stack,
		Source: FilesystemSourceRemover{}, IdleTTL: time.Second}
	if dedicatedConfig != "" {
		if _, err := quota.RefreshTier2AccountUsage(ctx, store.(*sftpstore.Store), db, account); err != nil {
			t.Fatal(err)
		}
	}
	if dedicatedConfig != "" {
		dedicatedObjects = append(dedicatedObjects, preserveDedicatedFixture(t, backing, fixtureRoot, keyToMove))
	}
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
	data, err := os.ReadFile(filepath.Join(visible, "region", regionName))
	if err != nil || !bytes.Equal(data, terrain) {
		t.Fatalf("FUSE cold read failed or returned different bytes: %v", err)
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
		if dedicatedConfig != "" {
			if _, err := quota.RefreshTier2AccountUsage(ctx, store.(*sftpstore.Store), db, account); err != nil {
				t.Fatal(err)
			}
		} else if err := db.ReconcileExternalUsage(index.USA, 0, time.Now()); err != nil {
			t.Fatal(err)
		}
		if dedicatedConfig != "" {
			dedicatedObjects = append(dedicatedObjects, preserveDedicatedFixture(t, backing, fixtureRoot, coldKey))
		}
		result, err := mover.Move(ctx, backing, coldKey)
		if err != nil || result.State != index.Warm {
			t.Fatalf("move seeded player target: %+v, %v", result, err)
		}
		checkColdClient(t, ctx, base, db, coldKey, port)
	}
}

// The disposable server can live on tmpfs while the backing store is on disk.
func moveSeedFile(source, destination string) error {
	err := os.Rename(source, destination)
	if !errors.Is(err, syscall.EXDEV) {
		return err
	}
	in, err := os.Open(source)
	if err != nil {
		return err
	}
	defer in.Close()
	info, err := in.Stat()
	if err != nil {
		return err
	}
	out, err := os.OpenFile(destination, os.O_WRONLY|os.O_CREATE|os.O_EXCL, info.Mode().Perm())
	if err != nil {
		return err
	}
	_, writeErr := io.Copy(out, in)
	modeErr := out.Chmod(info.Mode().Perm())
	closeErr := out.Close()
	if writeErr != nil || modeErr != nil || closeErr != nil {
		_ = os.Remove(destination)
		return errors.Join(writeErr, modeErr, closeErr)
	}
	if err := os.Chtimes(destination, info.ModTime(), info.ModTime()); err != nil {
		_ = os.Remove(destination)
		return err
	}
	return os.Remove(source)
}

func TestMoveSeedFile(t *testing.T) {
	for _, crossDevice := range []bool{false, true} {
		name := "same filesystem"
		if crossDevice {
			name = "different filesystems"
		}
		t.Run(name, func(t *testing.T) {
			sourceDir := t.TempDir()
			destinationDir := t.TempDir()
			if crossDevice {
				var err error
				destinationDir, err = os.MkdirTemp("/dev/shm", "fiesta-seed-test-")
				if err != nil {
					t.Skip("shared memory filesystem unavailable")
				}
				t.Cleanup(func() { _ = os.RemoveAll(destinationDir) })
				from, err := os.Stat(sourceDir)
				if err != nil {
					t.Fatal(err)
				}
				to, err := os.Stat(destinationDir)
				if err != nil {
					t.Fatal(err)
				}
				if from.Sys().(*syscall.Stat_t).Dev == to.Sys().(*syscall.Stat_t).Dev {
					t.Skip("temporary directories share a filesystem")
				}
			}
			source, destination := filepath.Join(sourceDir, "seed"), filepath.Join(destinationDir, "seed")
			if err := os.WriteFile(source, []byte("fixture"), 0640); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(source, 0640); err != nil {
				t.Fatal(err)
			}
			stamp := time.Unix(1700000000, 0)
			if err := os.Chtimes(source, stamp, stamp); err != nil {
				t.Fatal(err)
			}
			if err := moveSeedFile(source, destination); err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(destination)
			if err != nil || string(data) != "fixture" {
				t.Fatalf("moved data = %q, %v", data, err)
			}
			info, err := os.Stat(destination)
			if err != nil || info.Mode().Perm() != 0640 || !info.ModTime().Equal(stamp) {
				t.Fatalf("moved metadata = %v, %v", info, err)
			}
			if _, err := os.Stat(source); !os.IsNotExist(err) {
				t.Fatalf("source still present: %v", err)
			}
		})
	}
}

type fixtureObject struct {
	key  index.Key
	hash string
}

func preserveDedicatedFixture(t *testing.T, backing, copyRoot string, key index.Key) fixtureObject {
	t.Helper()
	files, err := bundle.ScanRegion(context.Background(), backing, key)
	if err != nil {
		t.Fatal(err)
	}
	for _, file := range files {
		name := filepath.Join(file.Component, file.Filename)
		destination := filepath.Join(copyRoot, name)
		if err := os.MkdirAll(filepath.Dir(destination), 0700); err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(filepath.Join(backing, name))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(destination, data, os.FileMode(file.Mode)); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(destination, file.ModTime, file.ModTime); err != nil {
			t.Fatal(err)
		}
	}
	hash := index.BundleManifestHash(files)
	copied, err := bundle.ScanRegion(context.Background(), copyRoot, key)
	if err != nil || index.BundleManifestHash(copied) != hash {
		t.Fatalf("cannot verify preserved synthetic fixture: %v", err)
	}
	return fixtureObject{key, hash}
}

func dedicatedVolumeTestConfig(t *testing.T, filename string) (sftptransport.Config, string, int64) {
	t.Helper()
	if !filepath.IsAbs(filename) || filepath.Clean(filename) != filename {
		t.Fatal("dedicated volume config must be a clean absolute path")
	}
	fd, err := unix.Open(filename, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal("cannot open private dedicated volume config")
	}
	file := os.NewFile(uintptr(fd), filename)
	defer file.Close()
	var stat unix.Stat_t
	if err := unix.Fstat(fd, &stat); err != nil || stat.Mode&unix.S_IFMT != unix.S_IFREG ||
		stat.Mode&0077 != 0 || stat.Uid != uint32(os.Geteuid()) || stat.Nlink != 1 {
		t.Fatal("dedicated volume config must be an owned private regular file")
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
		Tier2LimitBytes  int64  `json:"tier2_limit_bytes"`
	}
	decoder := json.NewDecoder(io.LimitReader(file, 16*1024))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&raw); err != nil || decoder.Decode(&struct{}{}) != io.EOF {
		t.Fatal("invalid dedicated volume config")
	}
	limits, err := index.Tier2LimitsFor(raw.Tier2LimitBytes)
	if raw.VolumeImage == "" || raw.AccountRoot == "" || raw.AccountRoot != raw.TierRoot || err != nil || raw.Tier2LimitBytes != limits.Hard {
		t.Fatal("test requires the dedicated volume and an explicit hard limit")
	}
	cfg := sftptransport.Config{Address: raw.Address, Username: raw.Username, IdentityFile: raw.IdentityFile,
		HostKeySHA256: raw.HostKeySHA256, HostKeyAlgorithm: raw.HostKeyAlgorithm, Root: raw.TierRoot,
		QuotaVolumeImage: raw.VolumeImage, QuotaDriverSHA256: raw.DriverSHA256, ConnectTimeout: 5 * time.Second}
	if err := cfg.Validate(); err != nil {
		t.Fatal("invalid dedicated volume transport")
	}
	return cfg, raw.AccountRoot, limits.Hard
}

func removeDedicatedFixture(t *testing.T, store *sftpstore.Store, backing string, object fixtureObject) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	files, err := bundle.ScanRegion(ctx, backing, object.key)
	if err != nil || index.BundleManifestHash(files) != object.hash {
		t.Errorf("retaining synthetic remote object: matching local copy could not be verified: %v", err)
		return
	}
	if err := store.RemoveVerified(ctx, object.key, object.hash); err != nil {
		t.Errorf("retaining synthetic remote object after cleanup failed: %v", err)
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

func seedDisposableWorld(t *testing.T, jar, serverDir, plugin, base string, chunkX, chunkZ int64) {
	t.Helper()
	seedDisposableWorldMode(t, jar, serverDir, plugin, base, chunkX, chunkZ, "seed", "SEEDED:")
}

func seedDisposableWorldMode(t *testing.T, jar, serverDir, plugin, base string, chunkX, chunkZ int64, mode, receipt string) {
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
	args := []string{"-XX:ActiveProcessorCount=2", "-Xms512M", "-Xmx1G",
		"-Dfiesta.test.mode=" + mode, fmt.Sprintf("-Dfiesta.test.chunkX=%d", chunkX), fmt.Sprintf("-Dfiesta.test.chunkZ=%d", chunkZ),
		"-Dfiesta.test.result=" + filepath.Join(base, "seed-result")}
	if mode == "seed" {
		args = append(args, "-Dfiesta.test.seedRadius=3")
	}
	args = append(args, "-jar", jar, "nogui")
	cmd := exec.CommandContext(ctx, "java", args...)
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
	if err != nil || !strings.Contains(string(result), receipt) {
		t.Fatalf("disposable seed failed: %s, %v", result, err)
	}
}

func checkColdClient(t *testing.T, ctx context.Context, base string, db *index.Store, key index.Key, port int) {
	t.Helper()
	probe := exec.CommandContext(ctx, "node", "../../tests/cold-client.js", base)
	probe.Env = append(os.Environ(), "FIESTA_TEST_PORT="+strconv.Itoa(port),
		fmt.Sprintf("FIESTA_TEST_TARGET_CHUNK_X=%d", key.RegionX*32),
		fmt.Sprintf("FIESTA_TEST_TARGET_CHUNK_Z=%d", key.RegionZ*32))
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
		ClientElapsedMS      int64  `json:"clientElapsedMs"`
		LoginToChunkMS       int64  `json:"loginToChunkMs"`
		PositionToChunkMS    *int64 `json:"positionToChunkMs"`
		PositionToFirstMS    *int64 `json:"positionToFirstChunkMs"`
		ChunksBeforeTarget   *int64 `json:"chunksBeforeTarget"`
		TargetPositionWallMS *int64 `json:"targetPositionWallMs"`
		ReceivedAtMS         int64  `json:"receivedAtMs"`
	}
	if err := json.Unmarshal(data, &timing); err != nil || timing.LoginToChunkMS <= 0 {
		t.Fatalf("invalid client timing: %s, %v", data, err)
	}
	t.Logf("loopback client received target chunk %d ms after start, %d ms after login", timing.ClientElapsedMS, timing.LoginToChunkMS)
	result, err := os.ReadFile(filepath.Join(base, "cold-result"))
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(string(result), "\n") {
		if stamp, ok := strings.CutPrefix(line, "COLD_RESTORE_REQUESTED:"); ok {
			requestMS, err := strconv.ParseInt(stamp, 10, 64)
			if err != nil || requestMS <= 0 || timing.ReceivedAtMS < requestMS {
				t.Fatalf("invalid cold request timing: %q", stamp)
			}
			t.Logf("loopback target chunk received %d ms after Paper requested the teleport", timing.ReceivedAtMS-requestMS)
			if timing.TargetPositionWallMS != nil && *timing.TargetPositionWallMS >= requestMS {
				t.Logf("loopback target position received %d ms after Paper requested the teleport", *timing.TargetPositionWallMS-requestMS)
			}
		}
		if stamp, ok := strings.CutPrefix(line, "COLD_TARGET_SENT:"); ok {
			sentMS, err := strconv.ParseInt(stamp, 10, 64)
			if err != nil || sentMS <= 0 || sentMS > timing.ReceivedAtMS+1000 {
				t.Fatalf("invalid chunk send timing: %q", stamp)
			}
			t.Logf("loopback target chunk received %d ms after Paper's send event", timing.ReceivedAtMS-sentMS)
			if timing.TargetPositionWallMS != nil {
				t.Logf("Paper's target send event followed the position packet by %d ms", sentMS-*timing.TargetPositionWallMS)
			}
		}
	}
	if timing.PositionToChunkMS != nil {
		t.Logf("loopback target chunk received %d ms after the target position packet", *timing.PositionToChunkMS)
	}
	if timing.PositionToFirstMS != nil && timing.ChunksBeforeTarget != nil {
		t.Logf("loopback first chunk arrived %d ms after the target position, with %d chunk packets before the target", *timing.PositionToFirstMS, *timing.ChunksBeforeTarget)
	}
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

type loggedRestorer struct {
	t        *testing.T
	restorer *recall.Restorer
}

func (r *loggedRestorer) Restore(ctx context.Context, key index.Key) error {
	err := r.restorer.Restore(ctx, key)
	if err != nil {
		r.t.Logf("FUSE restore failed: %v", err)
	}
	return err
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
