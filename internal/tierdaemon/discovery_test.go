//go:build linux

package tierdaemon

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/eviction"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/transfer"
)

func TestDiscoveryBatchIsBoundedAndStopsOnGuardFailure(t *testing.T) {
	for _, scenario := range []string{"bounded", "empty", "busy", "oversized", "guard failure", "canceled"} {
		t.Run(scenario, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if scenario == "canceled" {
				cancel()
			}
			calls := 0
			err := discoverBatch(ctx, func(context.Context) (index.Key, error) {
				calls++
				switch scenario {
				case "empty":
					return index.Key{}, nil
				case "busy":
					return index.Key{Dimension: "overworld"}, transfer.ErrPaperBusy
				case "oversized":
					return index.Key{Dimension: "overworld"}, bundle.ErrRegionTooLarge
				case "guard failure":
					return index.Key{Dimension: "overworld"}, errDiscoveryGuard
				}
				return index.Key{Dimension: "overworld", RegionX: int64(calls)}, nil
			}, nil)
			wantCalls := 1
			if scenario == "bounded" || scenario == "oversized" {
				wantCalls = discoveryBatchSize
			} else if scenario == "canceled" {
				wantCalls = 0
			}
			wantErr := scenario == "guard failure" || scenario == "canceled"
			if calls != wantCalls || (err != nil) != wantErr {
				t.Fatalf("calls %d, error %v", calls, err)
			}
		})
	}
}

type discoveryGuard struct {
	permit *discoveryPermit
	err    error
}

func (g discoveryGuard) Acquire(context.Context, index.Key, []string) (transfer.Permit, error) {
	return g.permit, g.err
}

type discoveryPermit struct {
	evidence eviction.Evidence
	checks   int
	hook     func(int)
	closed   bool
	closeErr error
}

func (p *discoveryPermit) Snapshot(context.Context) (eviction.Evidence, error) {
	p.checks++
	if p.hook != nil {
		p.hook(p.checks)
	}
	return p.evidence, nil
}

func (p *discoveryPermit) Close() error { p.closed = true; return p.closeErr }

func TestObserveRegionRequiresHeldBarriersAndCompleteBundle(t *testing.T) {
	for _, scenario := range []string{"success", "busy", "acquire failed", "unverified", "stale", "future access", "player", "open", "new member", "invalid header", "duplicate", "canceled", "release failed"} {
		t.Run(scenario, func(t *testing.T) {
			root := t.TempDir()
			for _, component := range components {
				if err := os.Mkdir(filepath.Join(root, component), 0700); err != nil {
					t.Fatal(err)
				}
			}
			key := index.Key{Dimension: "overworld", RegionX: -2, RegionZ: 3}
			terrain := filepath.Join(root, "region", "r.-2.3.mca")
			data := make([]byte, 8192)
			if scenario == "invalid header" {
				data[2], data[3] = 3, 1
			}
			if err := os.WriteFile(terrain, data, 0600); err != nil {
				t.Fatal(err)
			}
			paths, err := bundle.RegionPaths(root, key)
			if err != nil {
				t.Fatal(err)
			}
			db, err := index.Open(filepath.Join(t.TempDir(), "index.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			now := time.Now()
			permit := &discoveryPermit{evidence: eviction.Evidence{
				ProximityBarrierHeld: true, ProximityBarrierAt: now, EvictionGateHeld: true, EvictionGateAt: now,
				PlayerSnapshotVerified: true, PlayerSnapshotAt: now, AccessVerified: true, AccessSnapshotAt: now,
				ChunkyBarrierHeld: true, ChunkyBarrierAt: now, FDScanVerified: true, FDScanAt: now,
			}}
			guard := discoveryGuard{permit: permit}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			switch scenario {
			case "busy":
				guard.err = transfer.ErrPaperBusy
			case "acquire failed":
				guard.err = errors.New("guard acquisition failed")
			case "unverified":
				permit.evidence.FDScanVerified = false
			case "stale":
				permit.evidence.PlayerSnapshotAt = now.Add(-time.Minute)
			case "future access":
				permit.evidence.RegionAccessAt = now.Add(time.Minute)
			case "player":
				permit.evidence.Players = []eviction.Position{{X: 1, Z: 1}}
			case "open":
				permit.evidence.OpenFDPaths = []string{terrain + " (deleted)"}
			case "new member":
				permit.hook = func(n int) {
					if n == 2 {
						if err := os.WriteFile(filepath.Join(root, "entities", "r.-2.3.mca"), make([]byte, 8192), 0600); err != nil {
							t.Fatal(err)
						}
					}
				}
			case "duplicate":
				files, err := bundle.ScanRegion(ctx, root, key)
				if err != nil {
					t.Fatal(err)
				}
				if err := db.InsertLocalBundle(key, files, now.Add(-24*time.Hour)); err != nil {
					t.Fatal(err)
				}
			case "canceled":
				cancel()
			case "release failed":
				permit.closeErr = errors.New("release failed")
			}
			err = observeRegion(ctx, db, root, key, paths, guard)
			if scenario == "success" {
				region, getErr := db.Get(key)
				if err != nil || getErr != nil || region.LastAccessed.Before(now) || region.State != index.Active || !permit.closed {
					t.Fatalf("observation: %+v, %v, %v", region, err, getErr)
				}
				return
			}
			if err == nil {
				t.Fatal("unsafe observation succeeded")
			}
			if scenario == "acquire failed" {
				if !errors.Is(err, errDiscoveryGuard) {
					t.Fatalf("acquisition failure was not reported: %v", err)
				}
				return
			}
			if scenario == "release failed" {
				if !errors.Is(err, errDiscoveryGuard) || !permit.closed {
					t.Fatalf("release failure was not reported: %v", err)
				}
				return
			}
			if scenario != "busy" && !permit.closed {
				t.Fatal("permit was not released")
			}
			if scenario != "duplicate" {
				if _, err := db.Get(key); !errors.Is(err, index.ErrNotFound) {
					t.Fatalf("failed observation changed index: %v", err)
				}
			}
		})
	}
}
