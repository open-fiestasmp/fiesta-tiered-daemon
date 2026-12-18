//go:build linux

package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/testutil"
)

func TestConfigAndOutputRequirePrivatePaths(t *testing.T) {
	dir := testutil.PrivateDir(t)
	path := filepath.Join(dir, "config.json")
	cfg := config{MinFreeBytes: 15 << 30, Backing: map[string]string{"overworld": "/a", "nether": "/b", "end": "/c"}, Visible: map[string]string{"overworld": "/d", "nether": "/e", "end": "/f"}}
	data, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := readConfig(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := readConfig(path); err == nil {
		t.Fatal("accepted public config")
	}
	if err := os.Chmod(path, 0600); err != nil {
		t.Fatal(err)
	}
	alias := path + ".alias"
	if err := os.Symlink(path, alias); err != nil {
		t.Fatal(err)
	}
	if _, err := readConfig(alias); err == nil {
		t.Fatal("accepted linked config")
	}
	if _, err := run(context.Background(), path, filepath.Join(dir, "output"), false, false); err == nil {
		t.Fatal("accepted incomplete runtime paths")
	}
	if _, err := os.Stat(filepath.Join(dir, "output")); !os.IsNotExist(err) {
		t.Fatal("created output in plan mode")
	}
}

func TestOverlaps(t *testing.T) {
	for _, pair := range [][2]string{{"/a", "/a"}, {"/a", "/a/b"}, {"/a/b", "/a"}} {
		if !overlaps(pair[0], pair[1]) {
			t.Fatalf("missed overlap: %v", pair)
		}
	}
	if overlaps("/a", "/ab") {
		t.Fatal("unrelated paths overlap")
	}
}
