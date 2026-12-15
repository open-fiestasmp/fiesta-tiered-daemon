package osquota

import (
	"context"
	"os"
	"testing"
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
