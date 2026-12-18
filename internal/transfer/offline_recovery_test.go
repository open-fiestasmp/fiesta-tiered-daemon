package transfer

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
)

type testOfflineGuard struct{}

func (testOfflineGuard) AcquireOffline(context.Context, string, index.Key) (io.Closer, error) {
	return io.NopCloser(strings.NewReader("")), nil
}

type stagedFixtureStore struct {
	Tier2Store
	stages    []objectstore.UploadStage
	discarded bool
}

func (s *stagedFixtureStore) UploadStages(context.Context) ([]objectstore.UploadStage, error) {
	return s.stages, nil
}

func (s *stagedFixtureStore) DiscardUploadStage(_ context.Context, _ objectstore.UploadStage, _ string) error {
	s.discarded = true
	s.stages = nil
	return nil
}

func (s *stagedFixtureStore) CheckStaging(context.Context) error {
	if len(s.stages) != 0 {
		return errors.New("stage remains")
	}
	return nil
}

func TestStartupRecoversOnlyIndexedUploadStages(t *testing.T) {
	for _, failure := range []string{"none", "no guard", "no reservation", "changed source", "wrong hash", "pinned"} {
		t.Run(failure, func(t *testing.T) {
			f := newMoveFixture(t)
			ctx := context.Background()
			files, err := bundle.ScanRegion(ctx, f.root, f.key)
			if err != nil {
				t.Fatal(err)
			}
			if err := f.db.ReplaceManifest(f.key, files); err != nil {
				t.Fatal(err)
			}
			if failure != "no reservation" {
				if err := f.db.TryReserve(index.USA, reservationID(f.key), 8192, false, f.now); err != nil {
					t.Fatal(err)
				}
			}
			region, err := f.db.Get(f.key)
			if err != nil {
				t.Fatal(err)
			}
			stage := objectstore.UploadStage{Name: strings.Repeat("a", 32), Key: f.key, BundleSHA256: region.SHA256}
			store := &stagedFixtureStore{Tier2Store: f.mover.Tier2, stages: []objectstore.UploadStage{stage}}
			f.mover.Tier2 = store
			if failure != "no guard" {
				f.mover.Offline = testOfflineGuard{}
			}
			switch failure {
			case "changed source":
				if err := os.WriteFile(filepath.Join(f.root, "region", "r.0.0.mca"), bytesWithMarker(8192, 8191), 0600); err != nil {
					t.Fatal(err)
				}
			case "wrong hash":
				store.stages[0].BundleSHA256 = strings.Repeat("1", 64)
			case "pinned":
				if err := f.db.SetPinned(f.key, true); err != nil {
					t.Fatal(err)
				}
			}
			r := StartupReconciler{Index: f.db, Mover: f.mover, Roots: map[string]string{"overworld": f.root}}
			err = r.Reconcile(ctx)
			if failure == "none" {
				if err != nil || !store.discarded {
					t.Fatalf("reconcile = %v, discarded = %v", err, store.discarded)
				}
				if _, err := f.db.GetReservation(reservationID(f.key)); !errors.Is(err, index.ErrNotFound) {
					t.Fatalf("reservation not released: %v", err)
				}
			} else if err == nil || store.discarded {
				t.Fatalf("unsafe recovery = %v, discarded = %v", err, store.discarded)
			}
		})
	}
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

func TestStartupRecoversUnpublishedReservation(t *testing.T) {
	for _, copied := range []bool{false, true} {
		t.Run(map[bool]string{false: "before upload", true: "after upload"}[copied], func(t *testing.T) {
			f := newMoveFixture(t)
			ctx := context.Background()
			files, err := bundle.ScanRegion(ctx, f.root, f.key)
			if err != nil {
				t.Fatal(err)
			}
			if err := f.db.ReplaceManifest(f.key, files); err != nil {
				t.Fatal(err)
			}
			if err := f.db.TryReserve(index.USA, reservationID(f.key), 8192, false, f.now); err != nil {
				t.Fatal(err)
			}
			if copied {
				if _, err := f.store.Put(ctx, f.root, f.key); err != nil {
					t.Fatal(err)
				}
			}
			f.mover.Offline = testOfflineGuard{}
			r := StartupReconciler{Index: f.db, Mover: f.mover, Roots: map[string]string{"overworld": f.root}}
			if err := r.Reconcile(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := f.db.GetReservation(reservationID(f.key)); !errors.Is(err, index.ErrNotFound) {
				t.Fatalf("reservation = %v", err)
			}
			region, err := f.db.Get(f.key)
			if err != nil || region.State != index.Active || region.Tier != index.India {
				t.Fatalf("region = %+v, %v", region, err)
			}
			if _, err := f.store.Verify(ctx, f.key, region.SHA256); !errors.Is(err, objectstore.ErrObjectAbsent) {
				t.Fatalf("remote object = %v", err)
			}
			if _, err := bundle.ScanRegion(ctx, f.root, f.key); err != nil {
				t.Fatalf("local source lost: %v", err)
			}
		})
	}
}

func TestStartupRetainsUnpublishedCopyWhenSourceChanged(t *testing.T) {
	f := newMoveFixture(t)
	ctx := context.Background()
	files, err := bundle.ScanRegion(ctx, f.root, f.key)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.db.ReplaceManifest(f.key, files); err != nil {
		t.Fatal(err)
	}
	if err := f.db.TryReserve(index.USA, reservationID(f.key), 8192, false, f.now); err != nil {
		t.Fatal(err)
	}
	manifest, err := f.store.Put(ctx, f.root, f.key)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(f.root, "region", "r.0.0.mca"), bytesWithMarker(8192, 8191), 0600); err != nil {
		t.Fatal(err)
	}
	f.mover.Offline = testOfflineGuard{}
	r := StartupReconciler{Index: f.db, Mover: f.mover, Roots: map[string]string{"overworld": f.root}}
	if err := r.Reconcile(ctx); err == nil {
		t.Fatal("changed source accepted")
	}
	if _, err := f.db.GetReservation(reservationID(f.key)); err != nil {
		t.Fatalf("reservation lost: %v", err)
	}
	if _, err := f.store.Verify(ctx, f.key, manifest.BundleSHA256); err != nil {
		t.Fatalf("remote copy lost: %v", err)
	}
}

func TestStartupRejectsUnknownReservation(t *testing.T) {
	f := newMoveFixture(t)
	if err := f.db.TryReserve(index.USA, "unknown", 8192, false, f.now); err != nil {
		t.Fatal(err)
	}
	r := StartupReconciler{Index: f.db, Mover: f.mover, Roots: map[string]string{"overworld": f.root}}
	if err := r.Reconcile(context.Background()); err == nil {
		t.Fatal("unknown reservation accepted")
	}
	if _, err := f.db.GetReservation("unknown"); err != nil {
		t.Fatalf("reservation lost: %v", err)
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

func (missingMemberStore) RemoveVerified(context.Context, index.Key, string) error {
	return os.ErrNotExist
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

type exitAfterRemoval struct{}

func (exitAfterRemoval) RemoveIfUnchanged(ctx context.Context, root string, key index.Key, files []index.BundleFile, missing bool) error {
	if err := (FilesystemSourceRemover{}).RemoveIfUnchanged(ctx, root, key, files, missing); err != nil {
		return err
	}
	os.Exit(23)
	return nil
}

func TestOfflineRecoveryAfterProcessExit(t *testing.T) {
	key := index.Key{Dimension: "overworld"}
	if os.Getenv("FIESTA_TEST_RECOVERY_CHILD") == "1" {
		db, err := index.Open(os.Getenv("FIESTA_TEST_RECOVERY_DB"))
		if err != nil {
			t.Fatal(err)
		}
		store, err := objectstore.New(os.Getenv("FIESTA_TEST_RECOVERY_STORE"))
		if err != nil {
			t.Fatal(err)
		}
		m := Mover{Index: db, Tier2: &fixtureStore{Store: store}, Source: exitAfterRemoval{}, Offline: testOfflineGuard{}}
		if err := m.RecoverOffline(context.Background(), os.Getenv("FIESTA_TEST_RECOVERY_ROOT"), key); err != nil {
			t.Fatal(err)
		}
		t.Fatal("child did not exit at the recovery boundary")
	}
	f := newMoveFixture(t)
	entities := filepath.Join(f.root, "entities")
	if err := os.MkdirAll(entities, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(entities, "r.0.0.mca"), make([]byte, 8192), 0600); err != nil {
		t.Fatal(err)
	}
	f.mover.Source = f.source
	f.source.failAfterFirstRemoval = true
	if _, err := f.mover.Move(context.Background(), f.root, f.key); err == nil {
		t.Fatal("expected interrupted source cleanup")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestOfflineRecoveryAfterProcessExit$")
	cmd.Env = append(os.Environ(), "FIESTA_TEST_RECOVERY_CHILD=1", "FIESTA_TEST_RECOVERY_DB="+f.dbPath,
		"FIESTA_TEST_RECOVERY_STORE="+f.storeRoot, "FIESTA_TEST_RECOVERY_ROOT="+f.root)
	output, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 23 {
		t.Fatalf("child exit = %v, output = %s", err, output)
	}
	region, err := f.db.Get(f.key)
	if err != nil || region.State != index.MigratingT2 || !region.PendingReady {
		t.Fatalf("crash marker = %+v, %v", region, err)
	}
	f.mover.Source = FilesystemSourceRemover{}
	f.mover.Offline = testOfflineGuard{}
	if err := f.mover.RecoverOffline(context.Background(), f.root, f.key); err != nil {
		t.Fatal(err)
	}
	region, err = f.db.Get(f.key)
	if err != nil || region.State != index.Warm || !region.RemoteReady || region.PendingReady {
		t.Fatalf("recovered region = %+v, %v", region, err)
	}
}
