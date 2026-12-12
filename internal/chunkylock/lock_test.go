package chunkylock

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestLockSerializesAcrossProcesses(t *testing.T) {
	path := filepath.Join(t.TempDir(), "active-task.lock")
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	lock, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	lease, err := lock.TryAcquire()
	if err != nil {
		t.Fatal(err)
	}
	if got := runLockHelper(t, path); got != "busy" {
		t.Fatalf("second process result = %q, want busy", got)
	}
	if err := lease.Close(); err != nil {
		t.Fatal(err)
	}
	if got := runLockHelper(t, path); got != "acquired" {
		t.Fatalf("second process result after release = %q, want acquired", got)
	}
}

func TestOpenRejectsSymlinkAndRelativePaths(t *testing.T) {
	path := filepath.Join(t.TempDir(), "lock")
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	link := path + ".link"
	if err := os.Symlink(path, link); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(link); err == nil {
		t.Fatal("symlink lock was accepted")
	}
	if _, err := Open("relative.lock"); err == nil {
		t.Fatal("relative lock path was accepted")
	}
}

func TestLockReportsLocalAndCrossProcessContention(t *testing.T) {
	path := filepath.Join(t.TempDir(), "active-task.lock")
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	lock, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	lease, err := lock.TryAcquire()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lock.TryAcquire(); !errors.Is(err, ErrBusy) {
		t.Fatalf("concurrent local acquisition error = %v, want ErrBusy", err)
	}
	if err := lease.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestJavaFileChannelLockInteroperability(t *testing.T) {
	java, err := exec.LookPath("java")
	if err != nil {
		t.Skip("java runtime is unavailable")
	}
	javac, err := exec.LookPath("javac")
	if err != nil {
		t.Skip("java compiler is unavailable")
	}
	dir := t.TempDir()
	source := `import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
public final class FileChannelLockProbe {
  public static void main(String[] args) throws Exception {
    try (FileChannel channel = FileChannel.open(Path.of(args[0]), StandardOpenOption.WRITE)) {
      try (FileLock lock = channel.tryLock()) {
        System.out.print(lock == null ? "busy" : "acquired");
      } catch (OverlappingFileLockException busy) {
        System.out.print("busy");
      }
    }
  }
}`
	sourcePath := filepath.Join(dir, "FileChannelLockProbe.java")
	if err := os.WriteFile(sourcePath, []byte(source), 0600); err != nil {
		t.Fatal(err)
	}
	if output, err := exec.Command(javac, "-d", dir, sourcePath).CombinedOutput(); err != nil {
		t.Fatalf("compile Java lock probe: %v: %s", err, output)
	}
	path := filepath.Join(dir, "active-task.lock")
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	lock, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	lease, err := lock.TryAcquire()
	if err != nil {
		t.Fatal(err)
	}
	probe := func() string {
		t.Helper()
		output, err := exec.Command(java, "-cp", dir, "FileChannelLockProbe", path).CombinedOutput()
		if err != nil {
			t.Fatalf("run Java lock probe: %v: %s", err, output)
		}
		return strings.TrimSpace(string(output))
	}
	if got := probe(); got != "busy" {
		t.Fatalf("Java FileChannel while Go lock held = %q, want busy", got)
	}
	if err := lease.Close(); err != nil {
		t.Fatal(err)
	}
	if got := probe(); got != "acquired" {
		t.Fatalf("Java FileChannel after Go release = %q, want acquired", got)
	}
}

func TestLockHelperProcess(t *testing.T) {
	path := os.Getenv("FIESTA_CHUNKY_LOCK_HELPER")
	if path == "" {
		return
	}
	lock, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	lease, err := lock.TryAcquire()
	if errors.Is(err, ErrBusy) {
		_, _ = os.Stdout.WriteString("busy")
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	_ = lease.Close()
	_, _ = os.Stdout.WriteString("acquired")
}

func runLockHelper(t *testing.T, path string) string {
	t.Helper()
	command := exec.Command(os.Args[0], "-test.run=^TestLockHelperProcess$")
	command.Env = append(os.Environ(), "FIESTA_CHUNKY_LOCK_HELPER="+path)
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("lock helper failed: %v: %s", err, output)
	}
	return strings.TrimSuffix(strings.TrimSpace(string(output)), "PASS")
}
