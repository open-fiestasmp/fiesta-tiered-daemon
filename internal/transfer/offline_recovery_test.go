package transfer

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
)

type testOfflineGuard struct{}

func (testOfflineGuard) AcquireOffline(context.Context, string, index.Key) (io.Closer, error) {
	return io.NopCloser(strings.NewReader("")), nil
}

func beginUnreadyMove(t *testing.T, f *moveFixture, copyRemote bool) {
	t.Helper()
	ctx := context.Background()
	files, err := bundle.ScanRegion(ctx, f.root, f.key)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.db.ReplaceManifest(f.key, files); err != nil {
		t.Fatal(err)
	}
	if err := f.db.BeginMove(f.key, index.USA, f.now); err != nil {
		t.Fatal(err)
	}
	if err := f.db.TryReserve(index.USA, reservationID(f.key), 8192, false, f.now); err != nil {
		t.Fatal(err)
	}
	if copyRemote {
		if _, err := f.store.Put(ctx, f.root, f.key); err != nil {
			t.Fatal(err)
		}
	}
}

func TestOfflineRecoveryRollsBackUnreadyMove(t *testing.T) {
	for _, copied := range []bool{false, true} {
		t.Run(map[bool]string{false: "no copy", true: "verified copy"}[copied], func(t *testing.T) {
			f := newMoveFixture(t)
			beginUnreadyMove(t, f, copied)
			f.mover.Offline = testOfflineGuard{}
			r := StartupReconciler{Index: f.db, Mover: f.mover, Roots: map[string]string{"overworld": f.root}}
			if err := r.Reconcile(context.Background()); err != nil {
				t.Fatal(err)
			}
			region, err := f.db.Get(f.key)
			if err != nil || region.State != index.Active || region.Tier != index.India || region.PendingReady {
				t.Fatalf("region = %+v, %v", region, err)
			}
			if _, err := os.Stat(filepath.Join(f.root, "region", "r.0.0.mca")); err != nil {
				t.Fatal(err)
			}
			if _, err := f.db.GetReservation(reservationID(f.key)); !errors.Is(err, index.ErrNotFound) {
				t.Fatalf("reservation = %v", err)
			}
			if _, err := f.store.Verify(context.Background(), f.key, region.SHA256); !errors.Is(err, objectstore.ErrObjectAbsent) {
				t.Fatalf("remote object = %v", err)
			}
		})
	}
}

func TestOfflineRecoveryRejectsMissingManifest(t *testing.T) {
	f := newMoveFixture(t)
	beginUnreadyMove(t, f, true)
	f.mover.Offline = testOfflineGuard{}
	f.mover.Tier2 = missingMemberStore{Tier2Store: f.mover.Tier2}
	if err := f.mover.RecoverOffline(context.Background(), f.root, f.key); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("recovery error = %v", err)
	}
	region, err := f.db.Get(f.key)
	if err != nil || region.State != index.MigratingT2 {
		t.Fatalf("region = %+v, %v", region, err)
	}
	if _, err := f.db.GetReservation(reservationID(f.key)); err != nil {
		t.Fatalf("reservation lost: %v", err)
	}
	if _, err := os.Stat(filepath.Join(f.root, "region", "r.0.0.mca")); err != nil {
		t.Fatal(err)
	}
}

type missingMemberStore struct{ Tier2Store }

func (missingMemberStore) Verify(context.Context, index.Key, string) (objectstore.Manifest, error) {
	return objectstore.Manifest{}, os.ErrNotExist
}

func TestOfflineRecoveryRequiresGuard(t *testing.T) {
	f := newMoveFixture(t)
	beginUnreadyMove(t, f, true)
	if err := f.mover.RecoverOffline(context.Background(), f.root, f.key); err == nil {
		t.Fatal("recovery without an offline guard succeeded")
	}
}

func TestOfflineRecoveryPreservesReadyMoveWhenRemoteFails(t *testing.T) {
	f := newMoveFixture(t)
	f.mover.Source = f.source
	f.source.failAfterFirstRemoval = true
	if _, err := f.mover.Move(context.Background(), f.root, f.key); err == nil {
		t.Fatal("expected interrupted source cleanup")
	}
	f.mover.Offline = testOfflineGuard{}
	f.mover.Tier2 = missingMemberStore{Tier2Store: f.mover.Tier2}
	if err := f.mover.RecoverOffline(context.Background(), f.root, f.key); err == nil {
		t.Fatal("recovery accepted a missing authoritative member")
	}
	region, err := f.db.Get(f.key)
	if err != nil || region.State != index.MigratingT2 || !region.PendingReady {
		t.Fatalf("pending marker lost: %+v, %v", region, err)
	}
}
