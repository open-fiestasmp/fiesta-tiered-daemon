package osquota

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/testutil"
)

func TestCollectRemoteQuotaOverPinnedSSH(t *testing.T) {
	const account = "/srv/fiesta"
	config := testutil.QuotaServer(t, account, 80_000_000_000)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	proof, err := CollectRemoteBtrfsSimpleQuota(ctx, config, account, 80_000_000_000)
	if err != nil {
		t.Fatal(err)
	}
	if proof.Authority() != config.Authority() || proof.TierRoot() != config.Root ||
		proof.Path() != account || proof.LimitBytes() != 80_000_000_000 || proof.UsedBytes() != 1024 {
		t.Fatalf("incorrect remote proof: %#v", proof)
	}
	config.HostKeySHA256 = "SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
	if proof, err := CollectRemoteBtrfsSimpleQuota(ctx, config, account, 80_000_000_000); err == nil || proof != (Proof{}) {
		t.Fatal("accepted an untrusted host")
	}
}

func TestRemoteQuotaRejectsWrongLimitAndAccount(t *testing.T) {
	config := testutil.QuotaServer(t, "/srv/fiesta", 80_000_000_000)
	for _, tc := range []struct {
		account string
		limit   int64
	}{
		{"/srv/other", 80_000_000_000},
		{"/srv/fiesta", 81_000_000_000},
	} {
		if proof, err := CollectRemoteBtrfsSimpleQuota(context.Background(), config, tc.account, tc.limit); err == nil || proof != (Proof{}) {
			t.Fatalf("accepted account %q limit %d", tc.account, tc.limit)
		}
	}
}

func TestRejectNestedMounts(t *testing.T) {
	root := "1 0 0:1 / / rw - btrfs /dev/test rw\n"
	for _, tc := range []struct {
		info string
		bad  bool
	}{
		{root, false},
		{root + "2 1 0:2 / /srv/fiesta/regions rw - tmpfs tmpfs rw\n", true},
		{root + "2 1 0:2 / /srv/fiesta/a\\040b rw - tmpfs tmpfs rw\n", true},
		{"", true},
		{"not mountinfo", true},
	} {
		err := rejectNestedMounts(tc.info, "/srv/fiesta")
		if (err != nil) != tc.bad {
			t.Fatalf("mountinfo %q: %v", strings.TrimSpace(tc.info), err)
		}
	}
}
