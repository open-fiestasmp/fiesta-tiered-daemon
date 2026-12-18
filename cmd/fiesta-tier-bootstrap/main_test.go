package main

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestConfigRequiresPrivateFileAndDisjointRoots(t *testing.T) {
	base := t.TempDir()
	cfg := config{
		StateDirectory: filepath.Join(base, "state"), ControlDirectory: filepath.Join(base, "control"),
		ChunkyLock: filepath.Join(base, "chunky.lock"), PaperService: "fixture.service",
		Roots: map[string]string{},
	}
	for _, dimension := range []string{"overworld", "nether", "end"} {
		cfg.Roots[dimension] = filepath.Join(base, dimension)
	}
	for _, path := range []string{cfg.StateDirectory, cfg.ControlDirectory, cfg.Roots["overworld"], cfg.Roots["nether"], cfg.Roots["end"]} {
		if err := os.Mkdir(path, 0700); err != nil {
			t.Fatal(err)
		}
	}
	if err := validate(cfg); err != nil {
		t.Fatal(err)
	}
	cfg.Roots["end"] = cfg.Roots["overworld"]
	if err := validate(cfg); err == nil {
		t.Fatal("overlapping roots accepted")
	}
	path := filepath.Join(base, "config.json")
	if err := os.WriteFile(path, []byte(`{"state_directory":"/tmp"}`), 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := readConfig(path); err == nil {
		t.Fatal("public config accepted")
	}
	if err := os.Chmod(path, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := readConfig(path); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(base, "link")
	if err := os.Symlink(path, link); err != nil {
		t.Fatal(err)
	}
	if _, err := readConfig(link); err == nil {
		t.Fatal("symlink config accepted")
	}
}

func TestRunRejectsInvalidConfigBeforeOpeningState(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(`{"unknown":true}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := run(context.Background(), path, io.Discard); err == nil {
		t.Fatal("invalid config accepted")
	}
}
