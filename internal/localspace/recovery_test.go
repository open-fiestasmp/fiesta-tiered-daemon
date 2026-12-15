package localspace

import (
	"context"
	"errors"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/testutil"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

type testSourceLease struct{ closed bool }

func (l *testSourceLease) Close() error {
	l.closed = true
	return nil
}

func TestRecoverAbandonedStage(t *testing.T) {
	parent := testutil.PrivateDir(t)
	root := filepath.Join(parent, "staging")
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	db := filepath.Join(parent, "ledger.db")
	writer, err := Open(db, 1)
	if err != nil {
		t.Fatal(err)
	}
	stage, err := writer.NewStage(context.Background(), root, 8192, testReference())
	if err != nil {
		t.Fatal(err)
	}
	id := stage.record.ID
	if _, err := OpenRecovery(db, 1); err == nil {
		t.Fatal("recovery opened while a writer held the ledger")
	}
	if err := writer.Close(); err == nil {
		t.Fatal("closed writer while a stage was active")
	}
	// Simulate process exit without running stage cleanup.
	writer.endStage()
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	_ = stage.stage.Close()
	_ = stage.dir.Close()
	_ = stage.root.Close()
	recovery, err := OpenRecovery(db, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer recovery.Close()
	if _, err := Open(db, 1); err == nil {
		t.Fatal("writer opened during recovery")
	}
	if _, err := recovery.reserveSpace(context.Background(), root, 1, testReference()); err == nil {
		t.Fatal("recovery ledger accepted a reservation")
	}
	verifyErr := errors.New("source unavailable")
	err = recovery.Recover(context.Background(), id, func(context.Context, Reference) (SourceLease, error) {
		return nil, verifyErr
	})
	if !errors.Is(err, verifyErr) {
		t.Fatalf("failed source verification: %v", err)
	}
	records, err := recovery.List(context.Background())
	if err != nil || len(records) != 1 || records[0].StageInode == "" {
		t.Fatalf("lost failed reservation: %#v, %v", records, err)
	}
	lease := &testSourceLease{}
	err = recovery.Recover(context.Background(), id, func(_ context.Context, ref Reference) (SourceLease, error) {
		if ref != testReference() {
			t.Fatalf("incorrect source reference: %#v", ref)
		}
		return lease, nil
	})
	if err != nil || !lease.closed {
		t.Fatalf("recovery: %v, lease closed %v", err, lease.closed)
	}
	records, err = recovery.List(context.Background())
	if err != nil || len(records) != 0 {
		t.Fatalf("reservation remains: %#v, %v", records, err)
	}
	if _, err := os.Stat(filepath.Join(root, ".fiesta-recall-"+id)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stage remains: %v", err)
	}
}

func TestRecoverRejectsReplacedStage(t *testing.T) {
	parent := testutil.PrivateDir(t)
	root := filepath.Join(parent, "staging")
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	db := filepath.Join(parent, "ledger.db")
	writer, err := Open(db, 1)
	if err != nil {
		t.Fatal(err)
	}
	stage, err := writer.NewStage(context.Background(), root, 8192, testReference())
	if err != nil {
		t.Fatal(err)
	}
	id := stage.record.ID
	name := filepath.Join(root, stage.name())
	if err := os.Rename(name, name+"-old"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(name, 0700); err != nil {
		t.Fatal(err)
	}
	_ = stage.stage.Close()
	_ = stage.dir.Close()
	_ = stage.root.Close()
	writer.endStage()
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	recovery, err := OpenRecovery(db, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer recovery.Close()
	if err := recovery.Recover(context.Background(), id, func(context.Context, Reference) (SourceLease, error) {
		t.Fatal("verified source for a replaced stage")
		return nil, nil
	}); err == nil {
		t.Fatal("accepted a replaced stage")
	}
	if _, err := os.Stat(name); err != nil {
		t.Fatalf("replacement was deleted: %v", err)
	}
}

func TestRecoveryLockAcrossProcesses(t *testing.T) {
	if os.Getenv("FIESTA_LEDGER_LOCK_HELPER") == "1" {
		ledger, err := OpenRecovery(os.Getenv("FIESTA_LEDGER_PATH"), 1)
		if err == nil {
			_ = ledger.Close()
			t.Fatal("exclusive recovery lock unexpectedly acquired")
		}
		return
	}
	path := filepath.Join(testutil.PrivateDir(t), "ledger.db")
	writer, err := Open(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	cmd := exec.Command(os.Args[0], "-test.run=^TestRecoveryLockAcrossProcesses$")
	cmd.Env = append(os.Environ(), "FIESTA_LEDGER_LOCK_HELPER=1", "FIESTA_LEDGER_PATH="+path)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("child recovery: %v, %s", err, output)
	}
}

func TestRecoverMissingStageAfterInterruptedCleanup(t *testing.T) {
	parent := testutil.PrivateDir(t)
	root := filepath.Join(parent, "staging")
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(parent, "ledger.db")
	writer, err := Open(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	stage, err := writer.NewStage(context.Background(), root, 8192, testReference())
	if err != nil {
		t.Fatal(err)
	}
	if err := stage.root.RemoveAll(stage.name()); err != nil {
		t.Fatal(err)
	}
	if err := stage.syncRoot(); err != nil {
		t.Fatal(err)
	}
	id := stage.record.ID
	_ = stage.stage.Close()
	_ = stage.dir.Close()
	_ = stage.root.Close()
	writer.endStage()
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	recovery, err := OpenRecovery(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer recovery.Close()
	lease := &testSourceLease{}
	if err := recovery.Recover(context.Background(), id, func(context.Context, Reference) (SourceLease, error) {
		return lease, nil
	}); err != nil || !lease.closed {
		t.Fatalf("recover missing stage: %v, closed %v", err, lease.closed)
	}
	records, err := recovery.List(context.Background())
	if err != nil || len(records) != 0 {
		t.Fatalf("reservation remains: %#v, %v", records, err)
	}
}

func TestAbandonFailedCleanupAllowsVerifiedRecovery(t *testing.T) {
	parent := testutil.PrivateDir(t)
	root := filepath.Join(parent, "staging")
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(parent, "ledger.db")
	writer, err := Open(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	stage, err := writer.NewStage(context.Background(), root, 8192, testReference())
	if err != nil {
		t.Fatal(err)
	}
	name := filepath.Join(root, stage.name())
	if err := os.Rename(name, name+"-original"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(name, 0700); err != nil {
		t.Fatal(err)
	}
	if err := stage.Cleanup(); err == nil {
		t.Fatal("cleanup accepted a replacement")
	}
	if err := stage.Abandon(); err != nil {
		t.Fatal(err)
	}
	if err := stage.Cleanup(); err == nil {
		t.Fatal("abandoned stage was cleaned without source verification")
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	recovery, err := OpenRecovery(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer recovery.Close()
	verify := func(context.Context, Reference) (SourceLease, error) { return &testSourceLease{}, nil }
	if err := recovery.Recover(context.Background(), stage.record.ID, verify); err == nil {
		t.Fatal("recovery removed a replacement stage")
	}
	if err := os.Remove(name); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(name+"-original", name); err != nil {
		t.Fatal(err)
	}
	if err := recovery.Recover(context.Background(), stage.record.ID, verify); err != nil {
		t.Fatal(err)
	}
}

func TestCleanupCanRetryAfterReservationReleaseFails(t *testing.T) {
	root := testutil.PrivateDir(t)
	ledger, err := Open(filepath.Join(root, "ledger.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer ledger.Close()
	stage, err := ledger.NewStage(context.Background(), root, 8192, testReference())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.db.Exec("CREATE TRIGGER block_release BEFORE DELETE ON reservations BEGIN SELECT RAISE(FAIL, 'blocked'); END"); err != nil {
		t.Fatal(err)
	}
	if err := stage.Cleanup(); err == nil {
		t.Fatal("cleanup released a blocked reservation")
	}
	if _, err := os.Stat(filepath.Join(root, stage.name())); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stage was not removed: %v", err)
	}
	if _, err := ledger.db.Exec("DROP TRIGGER block_release"); err != nil {
		t.Fatal(err)
	}
	if err := stage.Cleanup(); err != nil {
		t.Fatal(err)
	}
	if records, err := ledger.List(context.Background()); err != nil || len(records) != 0 {
		t.Fatalf("reservation remains: %#v, %v", records, err)
	}
}
