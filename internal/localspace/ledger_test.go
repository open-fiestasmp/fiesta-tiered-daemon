package localspace

import (
	"context"
	"errors"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/testutil"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func testReference() Reference {
	return Reference{Source: "tier2", Dimension: "overworld", BundleSHA256: strings.Repeat("a", 64)}
}

func TestLedgerRejectsUnsafePathsAndMissingRecoveryDatabase(t *testing.T) {
	root := testutil.PrivateDir(t)
	path := filepath.Join(root, "ledger.db")
	if _, err := OpenRecovery(path, 1); err == nil {
		t.Fatal("recovery created a missing database")
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected recovery database: %v", err)
	}
	if err := os.Chmod(root, 0777); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(path, 1); err == nil {
		t.Fatal("writable ledger directory accepted")
	}
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(path, path+".alias"); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(path, 1); err == nil {
		t.Fatal("hard-linked ledger accepted")
	}
}

func TestRecoveryRejectsIncompleteLedger(t *testing.T) {
	path := filepath.Join(testutil.PrivateDir(t), "ledger.db")
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if ledger, err := OpenRecovery(path, 1); err == nil {
		ledger.Close()
		t.Fatal("empty database accepted for recovery")
	}
	ledger, err := Open(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.db.Exec("DROP TABLE reservations"); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Close(); err != nil {
		t.Fatal(err)
	}
	if ledger, err := OpenRecovery(path, 1); err == nil {
		ledger.Close()
		t.Fatal("incomplete ledger accepted for recovery")
	}
}

func TestReservationsSurviveRestartAndShareCapacity(t *testing.T) {
	root := testutil.PrivateDir(t)
	path := filepath.Join(root, "ledger.db")
	first, err := Open(path, 100)
	if err != nil {
		t.Fatal(err)
	}
	first.free = func(int) (uint64, error) { return 1000, nil }
	r, err := first.reserveSpace(context.Background(), root, 500, testReference())
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	second, err := Open(path, 100)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	second.free = func(int) (uint64, error) { return 1000, nil }
	records, err := second.List(context.Background())
	if err != nil || len(records) != 1 || records[0] != r {
		t.Fatalf("records = %#v, %v", records, err)
	}
	if _, err := second.reserveSpace(context.Background(), root, 401, testReference()); !errors.Is(err, ErrInsufficient) {
		t.Fatalf("overcommitted after restart: %v", err)
	}
	if err := second.releaseSpace(context.Background(), r.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := second.reserveSpace(context.Background(), root, 900, testReference()); err != nil {
		t.Fatal(err)
	}
	if err := second.releaseSpace(context.Background(), r.ID); err == nil {
		t.Fatal("released an unknown reservation")
	}
	if _, err := Open(path, 99); err == nil {
		t.Fatal("accepted a different reserve for the same ledger")
	}
}

func TestConcurrentReservationsAcrossConnections(t *testing.T) {
	root := testutil.PrivateDir(t)
	path := filepath.Join(root, "ledger.db")
	first, err := Open(path, 100)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	second, err := Open(path, 100)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	for _, ledger := range []*Ledger{first, second} {
		ledger.free = func(int) (uint64, error) { return 1000, nil }
	}
	var wg sync.WaitGroup
	results := make(chan error, 20)
	for i := range 20 {
		wg.Add(1)
		go func(ledger *Ledger) {
			defer wg.Done()
			_, err := ledger.reserveSpace(context.Background(), root, 300, testReference())
			results <- err
		}([]*Ledger{first, second}[i%2])
	}
	wg.Wait()
	close(results)
	var passed int
	for err := range results {
		if err == nil {
			passed++
		} else if !errors.Is(err, ErrInsufficient) {
			t.Fatalf("unexpected reservation error: %v", err)
		}
	}
	if passed != 3 {
		t.Fatalf("accepted %d reservations, want 3", passed)
	}
}

func TestInvalidAndCanceledReservations(t *testing.T) {
	root := testutil.PrivateDir(t)
	ledger, err := Open(filepath.Join(root, "ledger.db"), 100)
	if err != nil {
		t.Fatal(err)
	}
	defer ledger.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := ledger.reserveSpace(ctx, root, 1, testReference()); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled reservation: %v", err)
	}
	for _, path := range []string{"relative", root + "/../other"} {
		if _, err := ledger.reserveSpace(context.Background(), path, 1, testReference()); err == nil {
			t.Errorf("accepted path %s", path)
		}
	}
	if _, err := ledger.reserveSpace(context.Background(), root, 0, testReference()); err == nil {
		t.Fatal("accepted zero bytes")
	}
}

func TestStageCleanupUsesPinnedRoot(t *testing.T) {
	parent := testutil.PrivateDir(t)
	root := filepath.Join(parent, "stage")
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	ledger, err := Open(filepath.Join(parent, "ledger.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer ledger.Close()
	stage, err := ledger.NewStage(context.Background(), root, 4096, testReference())
	if err != nil {
		t.Fatal(err)
	}
	name := stage.name()
	moved := filepath.Join(parent, "moved")
	if err := os.Rename(root, moved); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, name), 0700); err != nil {
		t.Fatal(err)
	}
	if err := stage.Cleanup(); err != nil {
		t.Fatal(err)
	}
	if err := stage.Cleanup(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(moved, name)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("original stage remains: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, name)); err != nil {
		t.Fatalf("replacement stage was removed: %v", err)
	}
	records, err := ledger.List(context.Background())
	if err != nil || len(records) != 0 {
		t.Fatalf("reservation remains: %#v, %v", records, err)
	}
}

func TestStageSizeRejectsOverflow(t *testing.T) {
	if _, err := StageSize(math.MaxInt64, 1); err == nil {
		t.Fatal("accepted overflow")
	}
	if _, err := StageSize(1, 0); err == nil {
		t.Fatal("accepted empty manifest")
	}
}

func TestLedgerRejectsAnotherOrReplacedRoot(t *testing.T) {
	parent := testutil.PrivateDir(t)
	root := filepath.Join(parent, "stage")
	other := filepath.Join(parent, "other")
	for _, path := range []string{root, other} {
		if err := os.Mkdir(path, 0700); err != nil {
			t.Fatal(err)
		}
	}
	ledger, err := Open(filepath.Join(parent, "ledger.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer ledger.Close()
	r, err := ledger.reserveSpace(context.Background(), root, 4096, testReference())
	if err != nil {
		t.Fatal(err)
	}
	if err := ledger.releaseSpace(context.Background(), r.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.reserveSpace(context.Background(), other, 4096, testReference()); err == nil {
		t.Fatal("accepted a second staging root")
	}
	if err := os.Rename(root, root+"-old"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.reserveSpace(context.Background(), root, 4096, testReference()); err == nil {
		t.Fatal("accepted a replaced staging root")
	}
}

func TestCleanupRejectsReplacedStage(t *testing.T) {
	parent := testutil.PrivateDir(t)
	root := filepath.Join(parent, "staging")
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	ledger, err := Open(filepath.Join(parent, "ledger.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer ledger.Close()
	stage, err := ledger.NewStage(context.Background(), root, 4096, testReference())
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, stage.name())
	if err := os.Rename(path, path+"-moved"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	if err := stage.Cleanup(); err == nil {
		t.Fatal("removed a replacement stage")
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("replacement stage was removed: %v", err)
	}
	records, err := ledger.List(context.Background())
	if err != nil || len(records) != 1 {
		t.Fatalf("reservation lost: %#v, %v", records, err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(path+"-moved", path); err != nil {
		t.Fatal(err)
	}
	if err := stage.Cleanup(); err != nil {
		t.Fatal(err)
	}
}
