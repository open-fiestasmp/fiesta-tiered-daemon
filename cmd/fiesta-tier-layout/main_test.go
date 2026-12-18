package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLayoutConfigIsPrivateAndStrict(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "layout.json")
	write := func(data string, mode os.FileMode) {
		t.Helper()
		if err := os.WriteFile(path, []byte(data), mode); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(path, mode); err != nil {
			t.Fatal(err)
		}
	}
	input := `{"state_directory":"/state","visible":{"overworld":"/visible"},"backing":{"overworld":"/back"},"control_directory":"/control","chunky_lock":"/chunky","paper_service":"paper.service"}`
	write(input, 0600)
	cfg, err := readConfig(path)
	if err != nil || cfg.State != "/state" || cfg.Visible["overworld"] != "/visible" ||
		cfg.Backing["overworld"] != "/back" || cfg.PaperService != "paper.service" {
		t.Fatalf("config was not decoded: %v", err)
	}
	for _, bad := range []string{`{"unknown":true}`, `{} {}`, `{`} {
		write(bad, 0600)
		if _, err := readConfig(path); err == nil {
			t.Fatal("accepted invalid config")
		}
	}
	write(input, 0644)
	if _, err := readConfig(path); err == nil {
		t.Fatal("accepted non-private config")
	}
	write(input, 0600)
	link := filepath.Join(dir, "link")
	if err := os.Symlink(path, link); err != nil {
		t.Fatal(err)
	}
	if _, err := readConfig(link); err == nil {
		t.Fatal("accepted symlink config")
	}
}
