//go:build linux

package tierdaemon

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/sftpstore"
)

func TestPlanBoundsCandidatesAndAccountsForAllStorage(t *testing.T) {
	db, err := index.Open(filepath.Join(t.TempDir(), "index.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	now := time.Now()
	const mib int64 = 1 << 20
	for i, size := range []int64{10 * mib, 20 * mib, 30 * mib, 40 * mib, PilotMaxBytes + 1, 9000} {
		key := index.Key{Dimension: "overworld", RegionX: int64(i)}
		last := now.Add(-8 * time.Hour)
		if i == 3 {
			last = now.Add(-time.Hour)
		}
		region := index.Region{Key: key, Filename: fmt.Sprintf("r.%d.0.mca", i),
			Tier: index.India, State: index.Active, RawBytes: size, StoredBytes: size,
			SHA256: strings.Repeat("a", 64), LastAccessed: last, LastModified: last}
		if err := db.InsertLocal(region); err != nil {
			t.Fatal(err)
		}
		if i == 2 {
			if err := db.SetPinned(key, true); err != nil {
				t.Fatal(err)
			}
		}
	}
	q := index.Quota{HardLimit: index.Tier2HardLimit, HighWater: index.Tier2HighWater, ReservedBytes: 2000}
	usage := sftpstore.Usage{Tier2LogicalBytes: q.HighWater - int64(sftpstore.UploadHeadroomBytes) - 31*mib - 5000,
		ExternalLogicalBytes: 3000, FreeBytes: 100 << 30, MeasuredAt: now}
	plan, err := buildPlan(db, 0, 100<<20, 0, q, usage, now)
	if err != nil {
		t.Fatal(err)
	}
	if !plan.RemoteMeasured || plan.RemoteHeadroomBytes != 31*mib || plan.EstimatedReclaimBytes != 30*mib ||
		len(plan.Candidates) != 2 || plan.Candidates[0].Key.RegionX != 1 || plan.Candidates[1].Key.RegionX != 0 {
		t.Fatalf("unexpected plan: %+v", plan)
	}
	if _, err := db.GetQuota(index.USA); !errors.Is(err, index.ErrNotFound) {
		t.Fatalf("planning changed the quota: %v", err)
	}
	usage.FreeBytes = (15 << 30) + sftpstore.UploadHeadroomBytes + uint64(10*mib)
	plan, err = buildPlan(db, 0, 100<<20, 0, q, usage, now)
	if err != nil || plan.RemoteHeadroomBytes != 10*mib || len(plan.Candidates) != 1 || plan.Candidates[0].Bytes != 10*mib {
		t.Fatalf("filesystem reserve plan: %+v %v", plan, err)
	}
	usage.FreeBytes = 15 << 30
	plan, err = buildPlan(db, 100000, 200000, 90000, q, usage, now)
	if err != nil || len(plan.Candidates) != 0 || plan.RemoteHeadroomBytes != 0 || !plan.MoveBlockedByHeadroom {
		t.Fatalf("full filesystem plan: %+v %v", plan, err)
	}
	usage.MeasuredAt = now.Add(-index.ExternalUsageFreshness - time.Second)
	if _, err := buildPlan(db, 100000, 200000, 90000, q, usage, now); err == nil {
		t.Fatal("accepted stale remote usage")
	}
	usage.MeasuredAt = now.Add(time.Second)
	if _, err := buildPlan(db, 100000, 200000, 90000, q, usage, now); err == nil {
		t.Fatal("accepted future remote usage")
	}
}

func TestPlanRejectsInvalidTargetsAndClosedRuntime(t *testing.T) {
	f := newFixture(t)
	r, err := start(context.Background(), f.cfg, f.deps)
	if err != nil {
		t.Fatal(err)
	}
	free, total, err := filesystemSpace(f.cfg.StagingRoot)
	if err != nil || free == 0 || total < free {
		t.Fatalf("filesystem: %d %d %v", free, total, err)
	}
	if _, err := r.Plan(context.Background(), f.cfg.MinFreeBytes-1); err == nil {
		t.Fatal("accepted target below reserve")
	}
	if _, err := r.Plan(context.Background(), total+1); err == nil {
		t.Fatal("accepted target above capacity")
	}
	if free >= f.cfg.MinFreeBytes {
		plan, err := r.Plan(context.Background(), f.cfg.MinFreeBytes)
		if err != nil || plan.RemoteMeasured || len(plan.Candidates) != 0 {
			t.Fatalf("unneeded remote scan: %+v %v", plan, err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := r.Plan(ctx, f.cfg.MinFreeBytes); err == nil {
		t.Fatal("accepted canceled plan")
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Plan(context.Background(), f.cfg.MinFreeBytes); err == nil {
		t.Fatal("accepted closed runtime")
	}
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(f.cfg.StagingRoot, link); err != nil {
		t.Fatal(err)
	}
	if _, _, err := filesystemSpace(link); err == nil {
		t.Fatal("accepted symlink filesystem")
	}
}
