//go:build linux

package tierexport

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/testutil"
)

func TestStageDeltaStream(t *testing.T) {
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
	base := map[string]string{"overworld/removed.dat": strings.Repeat("0", 40)}
	reader := tar.NewReader(bytes.NewReader(stream.Bytes()))
	var changed string
	for {
		h, err := reader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if h.Typeflag != tar.TypeReg || !strings.Contains(h.Name, "/") {
			continue
		}
		hash := sha1.New()
		fmt.Fprintf(hash, "blob %d\x00", h.Size)
		if _, err := io.Copy(hash, reader); err != nil {
			t.Fatal(err)
		}
		base[h.Name] = hex.EncodeToString(hash.Sum(nil))
		if h.Name == "overworld/level.dat" {
			changed = h.Name
			base[h.Name] = strings.Repeat("1", 40)
		}
	}
	if changed == "" {
		t.Fatal("missing fixture file")
	}
	parent := testutil.PrivateDir(t)
	output := filepath.Join(parent, "delta")
	if err := StageDeltaStream(ctx, bytes.NewReader(stream.Bytes()), output, base, 1, 1<<20); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(output, "delta.json"))
	if err != nil {
		t.Fatal(err)
	}
	var delta struct {
		Version int                  `json:"version"`
		Files   map[string]DeltaFile `json:"files"`
		Missing []string             `json:"missing"`
	}
	if err := json.Unmarshal(data, &delta); err != nil {
		t.Fatal(err)
	}
	if delta.Version != 1 || !delta.Files[changed].Changed || len(delta.Missing) != 1 || delta.Missing[0] != "overworld/removed.dat" {
		t.Fatalf("unexpected delta: %+v", delta)
	}
	for name, entry := range delta.Files {
		_, err := os.Stat(filepath.Join(output, "files", name))
		if entry.Changed && err != nil || !entry.Changed && !os.IsNotExist(err) {
			t.Fatalf("unexpected staged file %s: %v", name, err)
		}
	}
	if err := StageDeltaStream(ctx, bytes.NewReader(stream.Bytes()), output, base, 1, 1<<20); err == nil {
		t.Fatal("replaced an existing delta")
	}
	delete(base, "overworld/removed.dat")
	complete := filepath.Join(parent, "complete")
	if err := StageDeltaStream(ctx, bytes.NewReader(stream.Bytes()), complete, base, 1, 1<<20); err != nil {
		t.Fatal(err)
	}
	data, err = os.ReadFile(filepath.Join(complete, "delta.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &delta); err != nil || delta.Missing == nil || len(delta.Missing) != 0 {
		t.Fatalf("empty missing list must be an array: %s %v", data, err)
	}
	for _, tc := range []struct {
		name  string
		data  []byte
		base  map[string]string
		limit uint64
	}{
		{"truncated", stream.Bytes()[:stream.Len()-512], base, 1 << 20},
		{"trailing", append(append([]byte(nil), stream.Bytes()...), 1), base, 1 << 20},
		{"limit", stream.Bytes(), base, 1},
		{"invalid base", stream.Bytes(), map[string]string{"../escape": "bad"}, 1 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := testutil.PrivateDir(t)
			if err := StageDeltaStream(ctx, bytes.NewReader(tc.data), filepath.Join(dir, "delta"), tc.base, 1, tc.limit); err == nil {
				t.Fatal("accepted invalid delta")
			}
			entries, err := os.ReadDir(dir)
			if err != nil || len(entries) != 0 {
				t.Fatalf("incomplete output remained: %v %v", entries, err)
			}
		})
	}
}
