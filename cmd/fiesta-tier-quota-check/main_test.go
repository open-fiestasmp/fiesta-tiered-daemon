package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/testutil"
)

func TestCheckUsesPinnedRemoteQuota(t *testing.T) {
	for _, limit := range []int64{0, 80_000_000_000} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			testCheckUsesPinnedRemoteQuota(t, limit)
		})
	}
}

func testCheckUsesPinnedRemoteQuota(t *testing.T, limit int64) {
	t.Helper()
	limits, err := index.Tier2LimitsFor(limit)
	if err != nil {
		t.Fatal(err)
	}
	transport := testutil.QuotaServer(t, "/srv/fiesta", limits.Hard)
	cfg := config{Address: transport.Address, Username: transport.Username, IdentityFile: transport.IdentityFile,
		HostKeySHA256: transport.HostKeySHA256, AccountRoot: "/srv/fiesta", TierRoot: transport.Root, Tier2LimitBytes: limit}
	data, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	filename := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(filename, data, 0600); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if err := check(context.Background(), filename, &output); err != nil {
		t.Fatal(err)
	}
	var result struct {
		Verified   bool  `json:"verified"`
		LimitBytes int64 `json:"limit_bytes"`
		UsedBytes  int64 `json:"used_bytes"`
	}
	if err := json.Unmarshal(output.Bytes(), &result); err != nil || !result.Verified ||
		result.LimitBytes != limits.Hard || result.UsedBytes != 1024 {
		t.Fatalf("unexpected result %s: %v", output.String(), err)
	}
}

func TestReadConfigRejectsUnsafeFiles(t *testing.T) {
	dir := t.TempDir()
	filename := filepath.Join(dir, "config")
	if err := os.WriteFile(filename, []byte("{}"), 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := readConfig(filename); err == nil {
		t.Fatal("accepted a public config")
	}
	if err := os.Chmod(filename, 0600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link")
	if err := os.Symlink(filename, link); err != nil {
		t.Fatal(err)
	}
	if _, err := readConfig(link); err == nil {
		t.Fatal("accepted a symlink")
	}
	for _, data := range []string{`{"unknown":1}`, `{} {}`, `{"address":`} {
		if err := os.WriteFile(filename, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := readConfig(filename); err == nil {
			t.Fatalf("accepted invalid config %q", data)
		}
	}
}
