package quota

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
)

type usageRecorder struct {
	tier  index.Tier
	bytes int64
	at    time.Time
}

func (r *usageRecorder) ReconcileExternalUsage(tier index.Tier, bytes int64, at time.Time) error {
	r.tier, r.bytes, r.at = tier, bytes, at
	return nil
}

func TestMeasureExternalRootsSumsRegularFiles(t *testing.T) {
	first := t.TempDir()
	second := t.TempDir()
	if err := os.Mkdir(filepath.Join(first, "nested"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(first, "one.pack"), []byte("12345"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(first, "nested", "two.pack"), []byte("123456"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(second, "three.pack"), []byte("1234"), 0600); err != nil {
		t.Fatal(err)
	}
	got, err := MeasureExternalRoots([]string{first, second})
	if err != nil {
		t.Fatal(err)
	}
	if got != 15 {
		t.Fatalf("external usage = %d bytes, want 15", got)
	}
}

func TestMeasureExternalRootsRejectsUnsafeRoots(t *testing.T) {
	root := t.TempDir()
	nested := filepath.Join(root, "nested")
	if err := os.Mkdir(nested, 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := MeasureExternalRoots([]string{root, nested}); err == nil {
		t.Fatal("overlapping roots were accepted")
	}
	if _, err := MeasureExternalRoots([]string{root, root}); err == nil {
		t.Fatal("duplicate roots were accepted")
	}
	if _, err := MeasureExternalRoots([]string{"relative/path"}); err == nil {
		t.Fatal("relative root was accepted")
	}
}

func TestMeasureExternalRootsRejectsSymlinks(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(t.TempDir(), "outside.pack")
	if err := os.WriteFile(target, []byte("secret"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, filepath.Join(root, "linked.pack")); err != nil {
		t.Fatal(err)
	}
	if _, err := MeasureExternalRoots([]string{root}); err == nil {
		t.Fatal("symlink in external-usage tree was accepted")
	}
}

func TestRefreshTier2UsageReportsMeasuredBytes(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "archive.pack"), []byte("1234567"), 0600); err != nil {
		t.Fatal(err)
	}
	reporter := &usageRecorder{}
	at := time.Now()
	got, err := RefreshTier2Usage(reporter, []string{root}, at)
	if err != nil {
		t.Fatal(err)
	}
	if got != 7 || reporter.tier != index.USA || reporter.bytes != 7 || !reporter.at.Equal(at) {
		t.Fatalf("reported usage = %d, recorder = %#v", got, reporter)
	}
}
