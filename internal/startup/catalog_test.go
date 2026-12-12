package startup

import (
	"context"
	"errors"
	"testing"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/regionfs"
)

type testRecovery struct {
	err   error
	calls int
}

func (r *testRecovery) Reconcile(context.Context) error {
	r.calls++
	return r.err
}

type testCatalog struct {
	prepareCalls int
}

func (c *testCatalog) PrepareMount(context.Context) error {
	c.prepareCalls++
	return nil
}

func (*testCatalog) Lookup(context.Context, string) (regionfs.FileMeta, bool, error) {
	return regionfs.FileMeta{}, false, nil
}

func (*testCatalog) List(context.Context) ([]regionfs.FileMeta, error) { return nil, nil }
func (*testCatalog) Restore(context.Context, string) error             { return nil }

func TestPrepareMountRunsRecoveryBeforeCatalogPreflight(t *testing.T) {
	base := &testCatalog{}
	recovery := &testRecovery{}
	catalog, err := NewCatalog(base, recovery)
	if err != nil {
		t.Fatal(err)
	}
	if err := catalog.PrepareMount(context.Background()); err != nil {
		t.Fatal(err)
	}
	if recovery.calls != 1 || base.prepareCalls != 1 {
		t.Fatalf("recovery calls=%d base preflight calls=%d", recovery.calls, base.prepareCalls)
	}
}

func TestPrepareMountBlocksCatalogWhenRecoveryFails(t *testing.T) {
	base := &testCatalog{}
	recovery := &testRecovery{err: errors.New("remote unavailable")}
	catalog, err := NewCatalog(base, recovery)
	if err != nil {
		t.Fatal(err)
	}
	if err := catalog.PrepareMount(context.Background()); err == nil {
		t.Fatal("mount preflight succeeded despite failed recovery")
	}
	if recovery.calls != 1 || base.prepareCalls != 0 {
		t.Fatalf("recovery calls=%d base preflight calls=%d", recovery.calls, base.prepareCalls)
	}
}
