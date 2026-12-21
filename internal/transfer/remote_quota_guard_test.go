package transfer

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/eviction"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/localspace"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/testutil"
)

type quotaLocation struct{ host, root, account string }

func (s quotaLocation) RemoteLocation() (string, string, string) {
	return s.host, s.root, s.account
}
func (quotaLocation) Put(context.Context, string, index.Key) (objectstore.Manifest, error) {
	return objectstore.Manifest{}, errors.New("unused")
}
func (quotaLocation) Verify(context.Context, index.Key, string) (objectstore.Manifest, error) {
	return objectstore.Manifest{}, errors.New("unused")
}
func (quotaLocation) RemoveVerified(context.Context, index.Key, string) error {
	return errors.New("unused")
}
func (quotaLocation) HoldVerified(context.Context, localspace.Reference) (localspace.SourceLease, error) {
	return nil, errors.New("unused")
}

func TestRemoteQuotaGuardBindsProofToStore(t *testing.T) {
	limits, _ := index.Tier2LimitsFor(0)
	config := testutil.QuotaServer(t, "/srv/fiesta", index.Tier2HardLimit)
	base := &descriptorTestPermit{pid: 1}
	guard := &RemoteQuotaGuard{
		Base: &chunkyTestGuard{permit: base}, Transport: config, AccountRoot: "/srv/fiesta",
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	permit, err := guard.Acquire(ctx, index.Key{Dimension: "overworld"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer permit.Close()
	evidence, err := permit.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	store := quotaLocation{config.Authority(), config.Root, "/srv/fiesta"}
	if err := verifyRemoteQuota(store, evidence, time.Now(), limits); err != nil {
		t.Fatal(err)
	}
	for _, wrong := range []quotaLocation{
		{"other", store.root, store.account},
		{store.host, "/other", store.account},
		{store.host, store.root, "/other"},
	} {
		if err := verifyRemoteQuota(wrong, evidence, time.Now(), limits); err == nil {
			t.Fatal("accepted quota proof for a different store")
		}
	}
	if err := verifyRemoteQuota(store, eviction.Evidence{}, time.Now(), limits); err == nil {
		t.Fatal("accepted missing quota proof")
	}
	if err := verifyRemoteQuota(store, evidence, evidence.OSQuota.MeasuredAt().Add(eviction.FreshEvidenceAge+time.Second), limits); err == nil {
		t.Fatal("accepted stale quota proof")
	}
}

func TestRemoteQuotaGuardRequiresExplicitMatchingLimit(t *testing.T) {
	limits, _ := index.Tier2LimitsFor(80_000_000_000)
	config := testutil.QuotaServer(t, "/srv/fiesta", limits.Hard)
	guard := &RemoteQuotaGuard{Base: &chunkyTestGuard{permit: &descriptorTestPermit{pid: 1}},
		Transport: config, AccountRoot: "/srv/fiesta"}
	key := index.Key{Dimension: "overworld"}
	if permit, err := guard.Acquire(context.Background(), key, nil); err == nil {
		permit.Close()
		t.Fatal("accepted a larger OS quota with the default policy")
	}
	guard.Tier2LimitBytes = limits.Hard
	permit, err := guard.Acquire(context.Background(), key, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer permit.Close()
	evidence, err := permit.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	store := quotaLocation{config.Authority(), config.Root, "/srv/fiesta"}
	if err := verifyRemoteQuota(store, evidence, time.Now(), limits); err != nil {
		t.Fatal(err)
	}
	defaultLimits, _ := index.Tier2LimitsFor(0)
	if err := verifyRemoteQuota(store, evidence, time.Now(), defaultLimits); err == nil {
		t.Fatal("accepted the larger proof under the default policy")
	}
}
