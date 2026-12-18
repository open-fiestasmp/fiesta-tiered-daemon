//go:build linux

package tierexport

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/testutil"
)

func TestStreamSnapshotVerifiesWithoutFullLocalCopy(t *testing.T) {
	f, visible := snapshotFixture(t)
	ctx := context.Background()
	plan, err := Plan(ctx, f.db, f.roots)
	if err != nil {
		t.Fatal(err)
	}
	stage := testutil.PrivateDir(t)
	var archive bytes.Buffer
	if err := Stream(ctx, plan, f.store, f.ledger, stage, f.roots, visible, &archive); err != nil {
		t.Fatal(err)
	}
	data := append([]byte(nil), archive.Bytes()...)
	if err := VerifyStream(ctx, bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	for _, broken := range [][]byte{data[:len(data)-512], data[:len(data)-1024], append(append([]byte(nil), data...), 1)} {
		if err := VerifyStream(ctx, bytes.NewReader(broken)); err == nil {
			t.Fatal("accepted an incomplete or extended archive")
		}
	}
	changed := append([]byte(nil), data...)
	changed[1024] ^= 1
	if err := VerifyStream(ctx, bytes.NewReader(changed)); err == nil {
		t.Fatal("accepted changed archive data")
	}
	output := testutil.PrivateDir(t)
	reader := tar.NewReader(&archive)
	for {
		header, err := reader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		name := strings.TrimSuffix(header.Name, "/")
		if !filepath.IsLocal(name) {
			t.Fatal("unsafe archive path")
		}
		path := filepath.Join(output, name)
		if header.Typeflag == tar.TypeDir {
			if err := os.MkdirAll(path, 0700); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if header.Typeflag != tar.TypeReg {
			t.Fatal("unexpected archive entry")
		}
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, os.FileMode(header.Mode))
		if err != nil {
			t.Fatal(err)
		}
		_, copyErr := io.Copy(file, reader)
		if err := errors.Join(copyErr, file.Close()); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, header.ModTime, header.ModTime); err != nil {
			t.Fatal(err)
		}
	}
	if err := VerifySnapshot(ctx, output); err != nil {
		t.Fatal(err)
	}
	for name, want := range f.want {
		got, err := os.ReadFile(filepath.Join(output, "overworld", name))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("remote %s: %v", name, err)
		}
	}
	if pending, err := f.ledger.List(ctx); err != nil || len(pending) != 0 {
		t.Fatalf("staging reservations: %v", err)
	}
}

type failedWriter struct{}

func (failedWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestStreamFailureReleasesRecallStage(t *testing.T) {
	f, visible := snapshotFixture(t)
	ctx := context.Background()
	plan, err := Plan(ctx, f.db, f.roots)
	if err != nil {
		t.Fatal(err)
	}
	stage := testutil.PrivateDir(t)
	if err := Stream(ctx, plan, f.store, f.ledger, stage, f.roots, visible, failedWriter{}); err == nil {
		t.Fatal("accepted failed output")
	}
	if pending, err := f.ledger.List(ctx); err != nil || len(pending) != 0 {
		t.Fatalf("staging reservations: %v", err)
	}
	entries, err := os.ReadDir(stage)
	if err != nil || len(entries) != 0 {
		t.Fatalf("staging files: %v", err)
	}
}
