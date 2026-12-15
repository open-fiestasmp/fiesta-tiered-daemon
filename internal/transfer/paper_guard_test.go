//go:build linux

package transfer

import (
	"bufio"
	"context"
	"encoding/base64"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/regionfs"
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
	base, err := os.MkdirTemp("", "ft-paper-")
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
		"server.properties": "server-ip=127.0.0.1\nserver-port=25784\nonline-mode=false\nlevel-name=world\nview-distance=3\nsimulation-distance=3\nenable-query=false\nenable-rcon=false\n",
	} {
		if err := os.WriteFile(filepath.Join(serverDir, name), []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
	}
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
		root, err := regionfs.NewRoot(b, emptyCatalog{})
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
	cmd := exec.Command("java", "-XX:ActiveProcessorCount=2", "-Xms512M", "-Xmx1G",
		"-Dfiesta.worldTier.controlDirectory="+control, "-Dfiesta.worldTier.accessTrackingEnabled=true", "-jar", jar, "nogui")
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
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Second)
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
		probe.Env = append(os.Environ(), "FIESTA_TEST_PORT=25784")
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
}
