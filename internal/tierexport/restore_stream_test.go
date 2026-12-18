//go:build linux

package tierexport

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/testutil"
)

func TestRestoreStreamPublishesVerifiedWorlds(t *testing.T) {
	f, visible := snapshotFixture(t)
	ctx := context.Background()
	plan, err := Plan(ctx, f.db, f.roots)
	if err != nil {
		t.Fatal(err)
	}
	var stream bytes.Buffer
	if err := Stream(ctx, plan, f.store, f.ledger, testutil.PrivateDir(t), f.roots, visible, &stream); err != nil {
		t.Fatal(err)
	}
	parent := testutil.PrivateDir(t)
	final := filepath.Join(parent, "restored")
	if err := RestoreStream(ctx, &stream, final, 1, 100<<20); err != nil {
		t.Fatal(err)
	}
	if err := VerifySnapshot(ctx, final); err != nil {
		t.Fatal(err)
	}
	for _, dim := range dimensions {
		data, err := os.ReadFile(filepath.Join(final, dim, "level.dat"))
		if err != nil || string(data) != "world metadata "+dim {
			t.Fatalf("metadata %s: %v", dim, err)
		}
	}
	for name, want := range f.want {
		got, err := os.ReadFile(filepath.Join(final, "overworld", name))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("region %s: %v", name, err)
		}
	}
	if err := RestoreStream(ctx, bytes.NewReader(nil), final, 1, 100); err == nil {
		t.Fatal("replaced an existing restore")
	}
	if err := VerifySnapshot(ctx, final); err != nil {
		t.Fatal("existing restore changed:", err)
	}
}

func TestRestoreStreamRejectsFailuresAndRemovesStage(t *testing.T) {
	f, visible := snapshotFixture(t)
	ctx := context.Background()
	plan, err := Plan(ctx, f.db, f.roots)
	if err != nil {
		t.Fatal(err)
	}
	var archive bytes.Buffer
	if err := Stream(ctx, plan, f.store, f.ledger, testutil.PrivateDir(t), f.roots, visible, &archive); err != nil {
		t.Fatal(err)
	}
	data := archive.Bytes()
	corrupt := append([]byte(nil), data...)
	corrupt[1024] ^= 1
	for _, tc := range []struct {
		name    string
		data    []byte
		reserve uint64
		limit   uint64
	}{
		{"truncated", data[:len(data)-512], 1, 100 << 20},
		{"corrupt", corrupt, 1, 100 << 20},
		{"size limit", data, 1, 32},
		{"disk reserve", data, ^uint64(0), 100 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parent := testutil.PrivateDir(t)
			if err := RestoreStream(ctx, bytes.NewReader(tc.data), filepath.Join(parent, "restored"), tc.reserve, tc.limit); err == nil {
				t.Fatal("accepted an invalid restore")
			}
			entries, err := os.ReadDir(parent)
			if err != nil || len(entries) != 0 {
				t.Fatalf("failed restore left files: %v %v", entries, err)
			}
		})
	}
}

func TestRestoreStreamRejectsUnsafePathsAndCancelledContext(t *testing.T) {
	for _, header := range []*tar.Header{
		{Name: "../outside", Typeflag: tar.TypeReg, Mode: 0600},
		{Name: "overworld/../../outside", Typeflag: tar.TypeReg, Mode: 0600},
		{Name: "overworld/link", Typeflag: tar.TypeSymlink, Linkname: "../../outside", Mode: 0600},
		{Name: "overworld/link", Typeflag: tar.TypeLink, Linkname: "../../outside", Mode: 0600},
	} {
		var archive bytes.Buffer
		w := tar.NewWriter(&archive)
		if err := w.WriteHeader(header); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		parent := testutil.PrivateDir(t)
		if err := RestoreStream(context.Background(), &archive, filepath.Join(parent, "restored"), 1, 100); err == nil {
			t.Fatalf("accepted %s", header.Name)
		}
		entries, err := os.ReadDir(parent)
		if err != nil || len(entries) != 0 {
			t.Fatalf("unexpected staging: %v %v", entries, err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	parent := testutil.PrivateDir(t)
	if err := RestoreStream(ctx, bytes.NewReader(nil), filepath.Join(parent, "restored"), 1, 100); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled restore: %v", err)
	}
}
