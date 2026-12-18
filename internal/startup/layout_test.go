//go:build linux

package startup

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
)

type layoutGuard struct {
	denied bool
	held   bool
}

func (g *layoutGuard) AcquireOffline(ctx context.Context, root string, _ index.Key) (io.Closer, error) {
	if g.denied || ctx.Err() != nil {
		return nil, errors.New("offline guard unavailable")
	}
	if _, err := os.Stat(filepath.Join(root, "region")); err != nil {
		return nil, err
	}
	g.held = true
	return g, nil
}

func (g *layoutGuard) Close() error { g.held = false; return nil }

func layoutFixture(t *testing.T) (Layout, *Owner, *layoutGuard) {
	t.Helper()
	base := t.TempDir()
	l := Layout{State: filepath.Join(base, "state"), Visible: map[string]string{}, Backing: map[string]string{}}
	if err := os.Mkdir(l.State, 0700); err != nil {
		t.Fatal(err)
	}
	for _, dim := range layoutDimensions {
		l.Visible[dim], l.Backing[dim] = filepath.Join(base, "visible-"+dim), filepath.Join(base, "back-"+dim)
		for _, root := range []string{l.Visible[dim], l.Backing[dim]} {
			if err := os.Mkdir(root, 0700); err != nil {
				t.Fatal(err)
			}
		}
		for _, component := range layoutComponents {
			dir := filepath.Join(l.Visible[dim], component)
			if err := os.Mkdir(dir, 0750); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "data"), []byte(dim+"/"+component), 0600); err != nil {
				t.Fatal(err)
			}
		}
	}
	owner, err := AcquireOwner(filepath.Join(l.State, "owner.lock"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = owner.Close() })
	return l, owner, &layoutGuard{}
}

func checkLayoutData(t *testing.T, l Layout, relocated bool) {
	t.Helper()
	for _, dim := range layoutDimensions {
		for _, component := range layoutComponents {
			visible, backing := filepath.Join(l.Visible[dim], component), filepath.Join(l.Backing[dim], component)
			source, empty := visible, backing
			if relocated {
				source, empty = backing, visible
			}
			data, err := os.ReadFile(filepath.Join(source, "data"))
			if err != nil || string(data) != dim+"/"+component {
				t.Fatalf("%s/%s data changed: %v", dim, component, err)
			}
			if relocated {
				entries, err := os.ReadDir(empty)
				if err != nil || len(entries) != 0 {
					t.Fatalf("%s/%s is not an empty mount point: %v", dim, component, err)
				}
			} else if _, err := os.Lstat(empty); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("%s/%s unexpectedly exists: %v", dim, component, err)
			}
		}
	}
}

func TestLayoutResumesEveryInterruptedRename(t *testing.T) {
	for _, rollback := range []bool{false, true} {
		for failure := 1; failure <= 18; failure++ {
			t.Run(fmt.Sprintf("rollback=%t/rename=%d", rollback, failure), func(t *testing.T) {
				l, owner, guard := layoutFixture(t)
				ctx := context.Background()
				if rollback {
					if err := RelocateLayout(ctx, owner, guard, l, false); err != nil {
						t.Fatal(err)
					}
				}
				count := 0
				failAfterRename := func(from, to string) error {
					if !guard.held {
						t.Fatal("rename without offline guard")
					}
					if err := renameLayout(from, to); err != nil {
						return err
					}
					count++
					if count == failure {
						return errors.New("simulated interruption")
					}
					return nil
				}
				if err := relocateLayout(ctx, owner, guard, l, rollback, failAfterRename); err == nil || guard.held {
					t.Fatal("interruption or guard release was lost")
				}
				root, err := l.GuardRoot()
				if err != nil {
					t.Fatal(err)
				}
				journal, err := readLayoutJournal(filepath.Join(l.State, "layout-journal.json"))
				if err != nil {
					t.Fatal(err)
				}
				phase, err := layoutPhase(layoutPathsFor(l)[0], journal.Entries[0])
				if err != nil || (phase == 0 && root != l.Visible["overworld"]) ||
					(phase != 0 && root != l.Backing["overworld"]) {
					t.Fatalf("incorrect guard root for phase %d: %v", phase, err)
				}
				if err := RelocateLayout(ctx, owner, guard, l, rollback); err != nil {
					t.Fatal(err)
				}
				if err := RelocateLayout(ctx, owner, guard, l, rollback); err != nil {
					t.Fatalf("repeat: %v", err)
				}
				checkLayoutData(t, l, !rollback)
			})
		}
	}
}

func TestLayoutRejectsUnsafeState(t *testing.T) {
	for _, scenario := range []string{"guard", "index", "existing backing", "symlink", "changed placeholder", "journal mismatch", "canceled"} {
		t.Run(scenario, func(t *testing.T) {
			l, owner, guard := layoutFixture(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			switch scenario {
			case "guard":
				guard.denied = true
			case "index":
				if err := os.WriteFile(filepath.Join(l.State, "region-index.db"), nil, 0600); err != nil {
					t.Fatal(err)
				}
			case "existing backing":
				if err := os.Mkdir(filepath.Join(l.Backing["end"], "poi"), 0700); err != nil {
					t.Fatal(err)
				}
			case "symlink":
				if err := os.Symlink(l.Visible["end"], filepath.Join(l.Backing["end"], "poi")); err != nil {
					t.Fatal(err)
				}
			case "changed placeholder", "journal mismatch":
				if err := RelocateLayout(ctx, owner, guard, l, false); err != nil {
					t.Fatal(err)
				}
				if scenario == "changed placeholder" {
					if err := os.WriteFile(filepath.Join(l.Visible["end"], "poi", "unexpected"), nil, 0600); err != nil {
						t.Fatal(err)
					}
				} else {
					l.Backing["end"] = l.Backing["nether"]
				}
			case "canceled":
				cancel()
			}
			if err := RelocateLayout(ctx, owner, guard, l, false); err == nil || guard.held {
				t.Fatal("unsafe layout accepted or guard leaked")
			}
		})
	}
}
