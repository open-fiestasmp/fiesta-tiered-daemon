package procscan

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"

	"golang.org/x/sys/unix"
)

func TestScanOpenAndMappedFiles(t *testing.T) {
	dir := t.TempDir()
	openPath := filepath.Join(dir, "r.0.0.mca")
	mappedPath := filepath.Join(dir, "mapped file")
	for _, path := range []string{openPath, mappedPath} {
		if err := os.WriteFile(path, make([]byte, 4096), 0600); err != nil {
			t.Fatal(err)
		}
	}
	open, err := os.Open(openPath)
	if err != nil {
		t.Fatal(err)
	}
	defer open.Close()
	mapped, err := os.Open(mappedPath)
	if err != nil {
		t.Fatal(err)
	}
	data, err := unix.Mmap(int(mapped.Fd()), 0, 4096, unix.PROT_READ, unix.MAP_SHARED)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Munmap(data)
	if err := mapped.Close(); err != nil {
		t.Fatal(err)
	}
	snapshot, err := Scan(context.Background(), os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.At.IsZero() || !slices.Contains(snapshot.Paths, openPath) || !slices.Contains(snapshot.Paths, mappedPath) {
		t.Fatalf("missing open or mapped file: %#v", snapshot)
	}
	if err := os.Remove(openPath); err != nil {
		t.Fatal(err)
	}
	snapshot, err = Scan(context.Background(), os.Getpid())
	if err != nil || !slices.Contains(snapshot.Paths, openPath+" (deleted)") {
		t.Fatalf("missing deleted descriptor: %#v, %v", snapshot, err)
	}
}

func TestScanRejectsInvalidOrExitedProcesses(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := Scan(ctx, os.Getpid()); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled scan: %v", err)
	}
	if _, err := Scan(context.Background(), 0); err == nil {
		t.Fatal("accepted invalid PID")
	}
	child := exec.Command("/bin/true")
	if err := child.Run(); err != nil {
		t.Fatal(err)
	}
	if _, err := Scan(context.Background(), child.Process.Pid); err == nil {
		t.Fatal("accepted exited process")
	}
}

func TestMappingPath(t *testing.T) {
	for _, test := range []struct {
		line string
		want string
		bad  bool
	}{
		{"1000-2000 r--p 00000000 00:01 42 /a file (deleted)", "/a file (deleted)", false},
		{"1000-2000 rw-p 00000000 00:00 0", "", false},
		{"1000-2000 r-xp 00000000 00:00 0 [vdso]", "[vdso]", false},
		{"1000-2000 r--p 00000000 00:01 42 /a\\012b", "", true},
		{"invalid", "", true},
	} {
		got, err := mappingPath(test.line)
		if (err != nil) != test.bad || got != test.want {
			t.Errorf("mappingPath(%q) = %q, %v", test.line, got, err)
		}
	}
}

func TestScanChildProcess(t *testing.T) {
	if os.Getenv("FIESTA_PROCSCAN_HELPER") == "1" {
		path := os.Getenv("FIESTA_PROCSCAN_FILE")
		file, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		defer file.Close()
		data, err := unix.Mmap(int(file.Fd()), 0, 4096, unix.PROT_READ, unix.MAP_SHARED)
		if err != nil {
			t.Fatal(err)
		}
		defer unix.Munmap(data)
		fmt.Println("ready")
		_, _ = io.Copy(io.Discard, os.Stdin)
		return
	}

	path := filepath.Join(t.TempDir(), "child-region.mca")
	if err := os.WriteFile(path, make([]byte, 4096), 0600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestScanChildProcess$")
	cmd.Env = append(os.Environ(), "FIESTA_PROCSCAN_HELPER=1", "FIESTA_PROCSCAN_FILE="+path)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = stdin.Close()
		_ = cmd.Wait()
	}()
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil || line != "ready\n" {
		t.Fatalf("helper readiness: %q, %v", line, err)
	}
	snapshot, err := Scan(context.Background(), cmd.Process.Pid)
	if err != nil || !slices.Contains(snapshot.Paths, path) {
		t.Fatalf("child descriptor missing: %#v, %v", snapshot, err)
	}
}
