package osquota

import (
	"context"
	"strings"
	"testing"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/testutil"
)

func TestVolumeUsage(t *testing.T) {
	const limit = int64(30_000_000_000)
	for _, tc := range []struct {
		input string
		used  int64
		valid bool
	}{
		{`{"capacity":29880705024,"free":29000000000}`, 1000000000, true},
		{`{"capacity":30000000001,"free":1}`, 0, false},
		{`{"capacity":100,"free":50}`, 0, false},
		{`{"capacity":30000000000,"free":30000000001}`, 0, false},
		{`{"capacity":30000000000,"free":-1}`, 0, false},
		{`{"capacity":30000000000,"free":0,"other":1}`, 0, false},
		{`{"capacity":30000000000,"free":0} {}`, 0, false},
	} {
		used, err := parseVolumeUsage([]byte(tc.input), limit)
		if (err == nil) != tc.valid || used != tc.used {
			t.Fatalf("%s: used %d, error %v", tc.input, used, err)
		}
	}
}

func TestRemoteVolumeProofIncludesOtherAccountFiles(t *testing.T) {
	const limit = int64(100_000_000_000)
	const root = "/srv/fiesta-volume/mount/regions"
	cfg := testutil.SSHServer(t, root, func(command string) (string, uint32) {
		if !strings.Contains(command, "external_allocated") {
			return "", 1
		}
		return `{"capacity":99600000000,"free":98400000000,"image_allocated":2000000000,"external_allocated":62000000000}`, 0
	})
	cfg.QuotaVolumeImage = "/srv/fiesta-volume/volume.ext4"
	cfg.QuotaDriverSHA256 = strings.Repeat("a", 64)
	proof, err := CollectRemoteQuota(context.Background(), cfg, root, limit)
	if err != nil || proof.UsedBytes() != 2_000_000_000 || proof.ExternalBytes() != 62_000_000_000 {
		t.Fatalf("volume proof: used %d, external %d, error %v", proof.UsedBytes(), proof.ExternalBytes(), err)
	}
}

func TestAccountVolumeUsage(t *testing.T) {
	const limit = int64(100_000_000_000)
	for _, tc := range []struct {
		input          string
		used, external int64
		valid          bool
	}{
		{`{"capacity":99600000000,"free":98400000000,"image_allocated":300000000,"external_allocated":62000000000}`, 1_600_000_000, 62_000_000_000, true},
		{`{"capacity":99600000000,"free":98400000000,"image_allocated":2000000000,"external_allocated":62000000000}`, 2_000_000_000, 62_000_000_000, true},
		{`{"capacity":99600000000,"free":98400000000,"image_allocated":2000000000}`, 0, 0, false},
		{`{"capacity":99600000000,"free":98400000000,"image_allocated":2000000000,"external_allocated":99000000000}`, 0, 0, false},
		{`{"capacity":99600000000,"free":98400000000,"image_allocated":-1,"external_allocated":0}`, 0, 0, false},
		{`{"capacity":99600000000,"free":98400000000,"image_allocated":1,"external_allocated":0,"extra":0}`, 0, 0, false},
	} {
		used, external, err := parseAccountVolumeUsage([]byte(tc.input), limit)
		if (err == nil) != tc.valid || used != tc.used || external != tc.external {
			t.Fatalf("%s: used %d, external %d, error %v", tc.input, used, external, err)
		}
	}
}

func TestVolumeQuotaRejectsUnboundPathsAndPartialConfiguration(t *testing.T) {
	cfg := testutil.QuotaServer(t, "/srv/fiesta", 30_000_000_000)
	cfg.QuotaVolumeImage = "/srv/volume.ext4"
	if _, err := CollectRemoteQuota(context.Background(), cfg, "/srv/fiesta", 30_000_000_000); err == nil {
		t.Fatal("accepted a volume without a driver pin")
	}
	cfg.QuotaDriverSHA256 = "6e3b5404898c2e55cb97b75c79f7bf067d1fa3381647b458fb7904b43bc4927b"
	if _, err := CollectRemoteQuota(context.Background(), cfg, "/srv/fiesta", 30_000_000_000); err == nil {
		t.Fatal("accepted an unrelated volume root")
	}
}
