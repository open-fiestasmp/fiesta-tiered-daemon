package transfer

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/eviction"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/localspace"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/osquota"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/recall"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/testutil"
)

func recalledFixture(t *testing.T) (*moveFixture, index.Retirement) {
	t.Helper()
	f := newMoveFixture(t)
	for _, component := range []string{"entities", "poi"} {
		if err := os.Mkdir(filepath.Join(f.root, component), 0700); err != nil {
			t.Fatal(err)
		}
	}
	f.mover.Source = FilesystemSourceRemover{}
	if _, err := f.mover.Move(context.Background(), f.root, f.key); err != nil {
		t.Fatal(err)
	}
	stage := filepath.Join(t.TempDir(), "staging")
	if err := os.Mkdir(stage, 0700); err != nil {
		t.Fatal(err)
	}
	ledger, err := localspace.Open(filepath.Join(testutil.PrivateDir(t), "space.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ledger.Close() })
	restorer := recall.Restorer{Index: f.db, Source: f.store, Ledger: ledger,
		StagingRoot: stage, Roots: map[string]string{f.key.Dimension: f.root}}
	if err := restorer.Restore(context.Background(), f.key); err != nil {
		t.Fatal(err)
	}
	retirements, err := f.db.Retirements()
	if err != nil || len(retirements) != 1 {
		t.Fatalf("retirements: %v, %v", retirements, err)
	}
	return f, retirements[0]
}

func TestRetirementRequiresUnchangedLocalBundleAndHeldGuard(t *testing.T) {
	for _, change := range []string{"none", "local change", "pinned", "nearby player", "recent access", "missing quota", "size cap"} {
		t.Run(change, func(t *testing.T) {
			f, record := recalledFixture(t)
			ttl := time.Nanosecond
			switch change {
			case "local change":
				path := filepath.Join(f.root, "region", "r.0.0.mca")
				if err := os.WriteFile(path, []byte("changed"), 0600); err != nil {
					t.Fatal(err)
				}
			case "pinned":
				if err := f.db.SetPinned(f.key, true); err != nil {
					t.Fatal(err)
				}
			case "nearby player":
				f.guard.evidence.Players = []eviction.Position{{X: 0, Z: 0}}
			case "recent access":
				ttl = 4 * time.Hour
			case "missing quota":
				f.guard.evidence.OSQuota = osquota.Proof{}
			}
			retirer := Retirer{Index: f.db, Store: f.mover.Tier2, Guard: f.guard, IdleTTL: ttl}
			if change == "size cap" {
				retirer.MaxBytes = record.StoredBytes - 1
			}
			err := retirer.Retire(context.Background(), f.root, record)
			if change == "none" {
				if err != nil {
					t.Fatal(err)
				}
				if _, err := f.store.Verify(context.Background(), f.key, record.StoredSHA256); !errors.Is(err, objectstore.ErrObjectAbsent) {
					t.Fatalf("remote copy still present: %v", err)
				}
				records, err := f.db.Retirements()
				if err != nil || len(records) != 0 {
					t.Fatalf("retirement not completed: %v, %v", records, err)
				}
				return
			}
			if err == nil {
				t.Fatal("unsafe retirement was accepted")
			}
			if (change == "pinned" || change == "nearby player" || change == "recent access") && !errors.Is(err, ErrRetirementDeferred) {
				t.Fatalf("expected deferred retirement, got %v", err)
			}
			if _, err := f.store.Verify(context.Background(), f.key, record.StoredSHA256); err != nil {
				t.Fatalf("remote copy was lost: %v", err)
			}
		})
	}
}

type failedRetirementCommit struct {
	*index.Store
	fail bool
}

func (s *failedRetirementCommit) CompleteRetirement(record index.Retirement) error {
	if s.fail {
		s.fail = false
		return errors.New("injected commit failure")
	}
	return s.Store.CompleteRetirement(record)
}

func TestRetirementRetriesAfterRemoteRemovalBeforeIndexCommit(t *testing.T) {
	f, record := recalledFixture(t)
	db := &failedRetirementCommit{Store: f.db, fail: true}
	retirer := Retirer{Index: db, Store: f.mover.Tier2, Guard: f.guard, IdleTTL: time.Nanosecond}
	if err := retirer.Retire(context.Background(), f.root, record); err == nil {
		t.Fatal("expected injected commit failure")
	}
	if err := retirer.Retire(context.Background(), f.root, record); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if records, err := f.db.Retirements(); err != nil || len(records) != 0 {
		t.Fatalf("retirement still pending: %v, %v", records, err)
	}
}
