//go:build linux

package tierexport

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/testutil"
)

func TestReceiveStreamRetainsOnlyVerifiedArchive(t *testing.T) {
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
	data := stream.Bytes()
	parent := testutil.PrivateDir(t)
	final := filepath.Join(parent, "snapshot.tar")
	digest, err := ReceiveStream(ctx, bytes.NewReader(data), final, 1, 100<<20)
	if err != nil {
		t.Fatal(err)
	}
	want := sha256.Sum256(data)
	if digest != hex.EncodeToString(want[:]) {
		t.Fatal("incorrect archive digest")
	}
	got, err := os.ReadFile(final)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatal("stored archive differs:", err)
	}
	if _, err := ReceiveStream(ctx, bytes.NewReader(data), final, 1, 100<<20); err == nil {
		t.Fatal("replaced an existing backup")
	}
	for _, tc := range []struct {
		name    string
		data    []byte
		reserve uint64
		limit   uint64
	}{
		{"truncated", data[:len(data)-512], 1, 100 << 20},
		{"size limit", data, 1, 64},
		{"disk reserve", data, ^uint64(0), 100 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := testutil.PrivateDir(t)
			if _, err := ReceiveStream(ctx, bytes.NewReader(tc.data), filepath.Join(dir, "backup.tar"), tc.reserve, tc.limit); err == nil {
				t.Fatal("accepted invalid backup")
			}
			entries, err := os.ReadDir(dir)
			if err != nil || len(entries) != 0 {
				t.Fatalf("failed receive left files: %v %v", entries, err)
			}
		})
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := ReceiveStream(cancelled, bytes.NewReader(data), filepath.Join(parent, "cancelled.tar"), 1, 100<<20); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled receive: %v", err)
	}
}
