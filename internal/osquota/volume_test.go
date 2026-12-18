package osquota

import (
	"context"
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
