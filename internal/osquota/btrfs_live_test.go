package osquota

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/testutil"
)

func TestCollectRealBtrfsQuota(t *testing.T) {
	path := os.Getenv("FIESTA_BTRFS_TEST_SUBVOLUME")
	if path == "" {
		t.Skip("set FIESTA_BTRFS_TEST_SUBVOLUME to an isolated test subvolume")
	}
	const limit = 64 * 1024 * 1024
	proof, err := CollectBtrfsSimpleQuota(context.Background(), ExecRunner{}, path, limit)
	if err != nil {
		t.Fatal(err)
	}
	if proof.Path() != path || proof.LimitBytes() != limit || proof.UsedBytes() <= 0 {
		t.Fatalf("unexpected quota proof: %#v", proof)
	}
	if _, err := CollectBtrfsSimpleQuota(context.Background(), ExecRunner{}, path, limit+1); err == nil {
		t.Fatal("accepted a different quota limit")
	}
}

func TestCollectRealRemoteBtrfsQuota(t *testing.T) {
	account := os.Getenv("FIESTA_BTRFS_TEST_SUBVOLUME")
	if account == "" {
		t.Skip("set FIESTA_BTRFS_TEST_SUBVOLUME to an isolated test subvolume")
	}
	if err := os.Mkdir(filepath.Join(account, "regions"), 0700); err != nil {
		t.Fatal(err)
	}
	config := testutil.SSHServer(t, filepath.Join(account, "regions"), func(command string) (string, uint32) {
		output, err := exec.Command("sh", "-c", command).Output()
		if err != nil {
			return string(output), 1
		}
		return string(output), 0
	})
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	proof, err := CollectRemoteBtrfsSimpleQuota(ctx, config, account, 64*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	if proof.Authority() != config.Authority() || proof.TierRoot() != config.Root ||
		proof.Path() != account || proof.LimitBytes() != 64*1024*1024 || proof.UsedBytes() <= 0 {
		t.Fatalf("unexpected remote quota proof: %#v", proof)
	}
	if _, err := CollectRemoteBtrfsSimpleQuota(ctx, config, account, 65*1024*1024); err == nil {
		t.Fatal("accepted a different remote quota limit")
	}
}
