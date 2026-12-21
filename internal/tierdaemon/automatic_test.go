//go:build linux

package tierdaemon

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/chunkylock"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/transfer"
)

func TestAutomaticRequiresExplicitAuthorization(t *testing.T) {
	f := newFixture(t)
	f.cfg.Automatic = &AutomaticConfig{TargetFreeBytes: f.cfg.MinFreeBytes, IntervalSeconds: 300}
	if _, err := start(context.Background(), f.cfg, f.deps); err == nil {
		t.Fatal("automatic transfers accepted without pilot authorization")
	}
	for _, config := range []AutomaticConfig{
		{TargetFreeBytes: f.cfg.MinFreeBytes - 1, IntervalSeconds: 300},
		{TargetFreeBytes: f.cfg.MinFreeBytes, IntervalSeconds: 299},
		{TargetFreeBytes: f.cfg.MinFreeBytes, IntervalSeconds: 86401},
	} {
		if err := config.validate(f.cfg.MinFreeBytes); err == nil {
			t.Fatalf("accepted %+v", config)
		}
	}
	f.cfg.Automatic = nil
	f.cfg.AllowPilot = true
	f.cfg.Automatic = &AutomaticConfig{TargetFreeBytes: f.cfg.MinFreeBytes, IntervalSeconds: 300, RetireRetained: true}
	if _, err := start(context.Background(), f.cfg, f.deps); err == nil {
		t.Fatal("automatic retirement accepted without retirement authorization")
	}
	f.cfg.AllowPilot = false
	f.cfg.Automatic = nil
	r, err := start(context.Background(), f.cfg, f.deps)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if err := r.RunAutomatic(context.Background(), nil); err == nil {
		t.Fatal("scheduler started by default")
	}
}

func TestAutomaticDoesNotAcquireWriterBarriersWhenSpaceIsSufficient(t *testing.T) {
	f := newFixture(t)
	free, _, err := filesystemSpace(f.cfg.StagingRoot)
	if err != nil {
		t.Fatal(err)
	}
	if free < f.cfg.MinFreeBytes {
		t.Skip("filesystem has less than the required reserve")
	}
	f.cfg.AllowPilot = true
	f.cfg.Automatic = &AutomaticConfig{TargetFreeBytes: f.cfg.MinFreeBytes, IntervalSeconds: 300}
	r, err := start(context.Background(), f.cfg, f.deps)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var events []AutomaticEvent
	err = r.RunAutomatic(ctx, func(event AutomaticEvent) {
		events = append(events, event)
		cancel()
	})
	if err != nil || len(events) != 1 || events[0].State != "idle" {
		t.Fatalf("idle scheduler events: %+v, %v", events, err)
	}
	if _, err := r.index.Get(index.Key{Dimension: "overworld"}); !errors.Is(err, index.ErrNotFound) {
		t.Fatalf("idle scheduler indexed a region: %v", err)
	}
}

func TestShouldDiscover(t *testing.T) {
	for _, tc := range []struct {
		name   string
		plan   Plan
		retire bool
		want   bool
	}{
		{name: "local space sufficient", plan: Plan{LocalFreeBytes: 100, RemoteMeasured: true}},
		{name: "remote unmeasured"},
		{name: "blocked move without retirement", plan: Plan{RemoteMeasured: true, RemoteHeadroomBytes: 10000, MoveBlockedByHeadroom: true}, want: true},
		{name: "small headroom can discover smaller regions", plan: Plan{RemoteMeasured: true, RemoteHeadroomBytes: 10000, MoveBlockedByHeadroom: true}, retire: true, want: true},
		{name: "no headroom for discovery", plan: Plan{RemoteMeasured: true, MoveBlockedByHeadroom: true}, retire: true},
		{name: "no headroom or retirement", plan: Plan{RemoteMeasured: true}},
		{name: "discovery with retirement", plan: Plan{RemoteMeasured: true}, retire: true, want: true},
		{name: "headroom available", plan: Plan{RemoteMeasured: true, RemoteHeadroomBytes: 8192}, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := shouldDiscover(tc.plan, 100, tc.retire); got != tc.want {
				t.Fatalf("shouldDiscover = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestHasRetirementCandidate(t *testing.T) {
	f := newFixture(t)
	r, err := start(context.Background(), f.cfg, f.deps)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if found, err := r.hasRetirementCandidate(); err != nil || found {
		t.Fatalf("empty index: found %v, error %v", found, err)
	}
	now := time.Now()
	old := now.Add(-8 * time.Hour)
	hash := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	key := index.Key{Dimension: "overworld", RegionX: 42}
	region := index.Region{Key: key, Filename: "r.42.0.mca", Tier: index.India, State: index.Active,
		RawBytes: 8192, StoredBytes: 8192, SHA256: hash, LastAccessed: old, LastModified: old}
	if err := r.index.InsertLocal(region); err != nil {
		t.Fatal(err)
	}
	if err := r.index.ConfigureQuota(index.USA, index.Tier2HardLimit, index.Tier2HighWater, 0); err != nil {
		t.Fatal(err)
	}
	if err := r.index.ReconcileExternalUsage(index.USA, 0, old); err != nil {
		t.Fatal(err)
	}
	if err := r.index.TryReserve(index.USA, "fixture", 8192, false, old); err != nil {
		t.Fatal(err)
	}
	if err := r.index.BeginMove(key, index.USA, old); err != nil {
		t.Fatal(err)
	}
	if err := r.index.ReadyMove(key, index.USA, 8192, hash, hash, "fixture"); err != nil {
		t.Fatal(err)
	}
	if err := r.index.CommitMove(key, index.USA, old); err != nil {
		t.Fatal(err)
	}
	if err := r.index.BeginRecall(key, old); err != nil {
		t.Fatal(err)
	}
	if err := r.index.CommitRecall(key, 8192, hash, old); err != nil {
		t.Fatal(err)
	}
	if found, err := r.hasRetirementCandidate(); err != nil || !found {
		t.Fatalf("retained copy: found %v, error %v", found, err)
	}
	if err := r.index.SetPinned(key, true); err != nil {
		t.Fatal(err)
	}
	if found, err := r.hasRetirementCandidate(); err != nil || found {
		t.Fatalf("pinned copy: found %v, error %v", found, err)
	}
}

func TestAutomaticStep(t *testing.T) {
	key := index.Key{Dimension: "overworld", RegionX: 2, RegionZ: 3}
	candidate := Candidate{Key: key, Bytes: 8192}
	failed := errors.New("unavailable")
	for _, tc := range []struct {
		name      string
		plan      Plan
		planErr   error
		result    transfer.Result
		moveErr   error
		wantState string
		wantMove  bool
		wantStop  bool
	}{
		{name: "space available", plan: Plan{LocalFreeBytes: 100}, wantState: "idle"},
		{name: "unmeasured", plan: Plan{Candidates: []Candidate{candidate}}, wantState: "idle"},
		{name: "plan failed", planErr: failed, wantState: "deferred"},
		{name: "discovery guard failed", planErr: errDiscoveryGuard, wantState: "stopped", wantStop: true},
		{name: "no candidates", plan: Plan{RemoteMeasured: true}, wantState: "idle"},
		{name: "invalid size", plan: Plan{RemoteMeasured: true, Candidates: []Candidate{{Key: key, Bytes: PilotMaxBytes + 1}}}, wantState: "stopped", wantStop: true},
		{name: "guard busy", plan: Plan{RemoteMeasured: true, Candidates: []Candidate{candidate}}, moveErr: ErrPilotDeferred, wantState: "deferred", wantMove: true},
		{name: "uncertain move", plan: Plan{RemoteMeasured: true, Candidates: []Candidate{candidate}}, moveErr: failed, wantState: "stopped", wantMove: true, wantStop: true},
		{name: "unexpected result", plan: Plan{RemoteMeasured: true, Candidates: []Candidate{candidate}}, result: transfer.Result{State: index.Active}, wantState: "stopped", wantMove: true, wantStop: true},
		{name: "success", plan: Plan{RemoteMeasured: true, Candidates: []Candidate{candidate}}, result: transfer.Result{State: index.Warm, StoredBytes: 8192}, wantState: "moved", wantMove: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			moved := false
			event, err := automaticStep(context.Background(), 100,
				func(_ context.Context, target uint64) (Plan, error) {
					if target != 100 {
						t.Fatal("wrong target")
					}
					return tc.plan, tc.planErr
				}, func(_ context.Context, actual index.Key) (transfer.Result, error) {
					moved = true
					if actual != key {
						t.Fatal("wrong candidate")
					}
					return tc.result, tc.moveErr
				}, index.Key{})
			if event.State != tc.wantState || moved != tc.wantMove || (err != nil) != tc.wantStop {
				t.Fatalf("event %+v, moved %v, error %v", event, moved, err)
			}
		})
	}
}

func TestAutomaticStopsOnCancellationAndUncertainMove(t *testing.T) {
	config := AutomaticConfig{TargetFreeBytes: 100, IntervalSeconds: 300}
	ctx, cancel := context.WithCancel(context.Background())
	checks := 0
	err := runAutomatic(ctx, config, func(context.Context, uint64) (Plan, error) {
		checks++
		return Plan{}, nil
	}, nil, nil, func(event AutomaticEvent) { cancel() })
	if err != nil || checks != 1 {
		t.Fatalf("cancellation checks %d, error %v", checks, err)
	}
	ctx, cancel = context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	checks = 0
	err = runAutomatic(ctx, config, func(context.Context, uint64) (Plan, error) {
		checks++
		return Plan{RemoteMeasured: true, Candidates: []Candidate{{Bytes: 8192}}}, nil
	}, func(context.Context, index.Key) (transfer.Result, error) {
		return transfer.Result{}, errors.New("partial transfer")
	}, nil, nil)
	if err == nil || checks != 1 {
		t.Fatalf("uncertain move retried or ignored, checks %d, error %v", checks, err)
	}
}

func TestAutomaticRetirementOnlyUnderPressure(t *testing.T) {
	key := index.Key{Dimension: "overworld", RegionX: 1}
	failed := errors.New("removal acknowledgement lost")
	for _, tc := range []struct {
		name       string
		plan       Plan
		retireErr  error
		retireSize int64
		wantState  string
		wantCall   bool
		wantStop   bool
	}{
		{name: "local space available", plan: Plan{LocalFreeBytes: 100, RemoteMeasured: true}, wantState: "idle"},
		{name: "unmeasured", plan: Plan{}, wantState: "idle"},
		{name: "headroom available", plan: Plan{RemoteMeasured: true, RemoteHeadroomBytes: PilotMaxBytes}, wantState: "idle"},
		{name: "move available", plan: Plan{RemoteMeasured: true, Candidates: []Candidate{{Key: key, Bytes: 8192}}}, wantState: "moved"},
		{name: "no candidates to move", plan: Plan{RemoteMeasured: true}, wantState: "idle"},
		{name: "no candidate", plan: Plan{RemoteMeasured: true, MoveBlockedByHeadroom: true}, retireErr: errNoRetirementCandidate, wantState: "remote-full", wantCall: true},
		{name: "record disappeared during removal", plan: Plan{RemoteMeasured: true, MoveBlockedByHeadroom: true}, retireErr: index.ErrNotFound, wantState: "stopped", wantCall: true, wantStop: true},
		{name: "busy", plan: Plan{RemoteMeasured: true, MoveBlockedByHeadroom: true}, retireErr: chunkylock.ErrBusy, wantState: "retirement-deferred", wantCall: true},
		{name: "changed local copy", plan: Plan{RemoteMeasured: true, MoveBlockedByHeadroom: true}, retireErr: transfer.ErrRetirementDeferred, wantState: "retirement-deferred", wantCall: true},
		{name: "uncertain removal", plan: Plan{RemoteMeasured: true, MoveBlockedByHeadroom: true}, retireErr: failed, wantState: "stopped", wantCall: true, wantStop: true},
		{name: "invalid result", plan: Plan{RemoteMeasured: true, MoveBlockedByHeadroom: true}, retireSize: PilotMaxBytes + 1, wantState: "stopped", wantCall: true, wantStop: true},
		{name: "success", plan: Plan{RemoteMeasured: true, MoveBlockedByHeadroom: true}, retireSize: 8192, wantState: "retired", wantCall: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			called := false
			event, err := automaticCycle(context.Background(), 100,
				func(context.Context, uint64) (Plan, error) { return tc.plan, nil },
				func(context.Context, index.Key) (transfer.Result, error) {
					return transfer.Result{State: index.Warm, StoredBytes: 8192}, nil
				}, func(_ context.Context, after index.Key) (index.Key, int64, error) {
					called = true
					if after != key {
						t.Fatal("wrong retirement cursor")
					}
					return key, tc.retireSize, tc.retireErr
				}, index.Key{}, key)
			if event.State != tc.wantState || called != tc.wantCall || (err != nil) != tc.wantStop {
				t.Fatalf("event %+v, called %v, error %v", event, called, err)
			}
		})
	}
}

func TestAutomaticRotatesPastBusyCandidate(t *testing.T) {
	first := index.Key{Dimension: "overworld", RegionX: 1}
	second := index.Key{Dimension: "nether", RegionX: 2}
	plan := func(context.Context, uint64) (Plan, error) {
		return Plan{RemoteMeasured: true, Candidates: []Candidate{{Key: first, Bytes: 8192}, {Key: second, Bytes: 8192}}}, nil
	}
	move := func(_ context.Context, key index.Key) (transfer.Result, error) {
		if key == first {
			return transfer.Result{}, ErrPilotDeferred
		}
		return transfer.Result{State: index.Warm, StoredBytes: 8192}, nil
	}
	busy, err := automaticStep(context.Background(), 100, plan, move, index.Key{})
	if err != nil || busy.State != "deferred" || busy.Key != first {
		t.Fatalf("first pass %+v %v", busy, err)
	}
	next, err := automaticStep(context.Background(), 100, plan, move, busy.Key)
	if err != nil || next.State != "moved" || next.Key != second {
		t.Fatalf("second pass %+v %v", next, err)
	}
}
