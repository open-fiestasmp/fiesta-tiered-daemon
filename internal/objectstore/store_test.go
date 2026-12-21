package objectstore

import (
	"context"
	"encoding/binary"
	"errors"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/testutil"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/localspace"
)

func fixture(t *testing.T) (string, index.Key, map[string][]byte) {
	t.Helper()
	root := t.TempDir()
	key := index.Key{Dimension: "overworld", RegionX: -1, RegionZ: -1}
	want := map[string][]byte{
		"region/r.-1.-1.mca":   regionWithSidecar(),
		"region/c.-1.-32.mcc":  []byte("external terrain chunk"),
		"entities/r.-1.-1.mca": make([]byte, 8192),
		"poi/r.-1.-1.mca":      make([]byte, 8192),
	}
	for relative, data := range want {
		path := filepath.Join(root, relative)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	return root, key, want
}

func regionWithSidecar() []byte {
	data := make([]byte, 3*4096)
	location := 31 * 4
	data[location+2] = 2
	data[location+3] = 1
	binary.BigEndian.PutUint32(data[2*4096:2*4096+4], 1)
	data[2*4096+4] = 0x82
	return data
}

func TestPutFetchAndVerifyWholeRegionBundle(t *testing.T) {
	source, key, want := fixture(t)
	store, err := New(filepath.Join(t.TempDir(), "tier2"))
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := store.Put(context.Background(), source, key)
	if err != nil {
		t.Fatal(err)
	}
	if len(manifest.Files) != len(want) || manifest.RawBytes <= 0 || !validHash(manifest.BundleSHA256) {
		t.Fatalf("unexpected manifest: %#v", manifest)
	}
	verified, err := store.Verify(context.Background(), key, manifest.BundleSHA256)
	if err != nil || verified.BundleSHA256 != manifest.BundleSHA256 {
		t.Fatalf("verify manifest = %#v, err=%v", verified, err)
	}
	if _, err := store.Verify(context.Background(), key, strings.Repeat("f", 64)); err == nil {
		t.Fatal("bundle verified without matching the trusted index hash")
	}
	second, err := store.Put(context.Background(), source, key)
	if err != nil || second.BundleSHA256 != manifest.BundleSHA256 {
		t.Fatalf("idempotent put = %#v, err=%v", second, err)
	}
	prepared, err := store.Fetch(context.Background(), key, t.TempDir(), manifest.BundleSHA256, testLedger(t, 1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = prepared.Cleanup() })
	for relative, expected := range want {
		got, err := os.ReadFile(filepath.Join(prepared.Path, relative))
		if err != nil || string(got) != string(expected) {
			t.Fatalf("restored %s mismatch: err=%v", relative, err)
		}
	}
}

func TestConcurrentPutsPublishOneVerifiedObject(t *testing.T) {
	source, key, _ := fixture(t)
	store, err := New(filepath.Join(t.TempDir(), "tier2"))
	if err != nil {
		t.Fatal(err)
	}
	var wait sync.WaitGroup
	errs := make(chan error, 2)
	for range 2 {
		wait.Add(1)
		go func() {
			defer wait.Done()
			_, err := store.Put(context.Background(), source, key)
			errs <- err
		}()
	}
	wait.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	files, err := bundle.ScanRegion(context.Background(), source, key)
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := newManifest(key, files)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Verify(context.Background(), key, manifest.BundleSHA256); err != nil {
		t.Fatalf("published object failed verification: %v", err)
	}
}

func TestObjectOperationsRejectSymlinkedParents(t *testing.T) {
	source, key, _ := fixture(t)
	store, err := New(filepath.Join(t.TempDir(), "tier2"))
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := store.Put(context.Background(), source, key)
	if err != nil {
		t.Fatal(err)
	}
	parent := filepath.Join(store.root, "objects", key.Dimension)
	if err := os.Rename(parent, parent+".real"); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(parent+".real", parent); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := store.Verify(ctx, key, manifest.BundleSHA256); err == nil {
		t.Fatal("verified through a symlink")
	}
	if _, err := store.Fetch(ctx, key, t.TempDir(), manifest.BundleSHA256, testLedger(t, 1)); err == nil {
		t.Fatal("fetched through a symlink")
	}
	if _, err := store.Put(ctx, source, key); err == nil {
		t.Fatal("published through a symlink")
	}
	if err := store.RemoveVerified(ctx, key, manifest.BundleSHA256); err == nil {
		t.Fatal("removed through a symlink")
	}
	ref := localspace.Reference{Source: "local", Dimension: key.Dimension, RegionX: key.RegionX, RegionZ: key.RegionZ, BundleSHA256: manifest.BundleSHA256}
	if lease, err := store.HoldVerified(ctx, ref); err == nil {
		lease.Close()
		t.Fatal("leased through a symlink")
	}
	if err := os.Remove(parent); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(parent+".real", parent); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Verify(ctx, key, manifest.BundleSHA256); err != nil {
		t.Fatalf("original object changed: %v", err)
	}
}

func TestFetchAndDeleteSerializeForRemoteOnlyObject(t *testing.T) {
	source, key, want := fixture(t)
	store, err := New(filepath.Join(t.TempDir(), "tier2"))
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := store.Put(context.Background(), source, key)
	if err != nil {
		t.Fatal(err)
	}
	hold, err := store.lock(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	released := false
	release := func() {
		if !released {
			released = true
			hold()
		}
	}
	defer release()
	stagingRoot := t.TempDir()
	ledger := testLedger(t, 1)
	type fetchResult struct {
		prepared Prepared
		err      error
	}
	fetched := make(chan fetchResult, 1)
	go func() {
		prepared, err := store.Fetch(context.Background(), key, stagingRoot, manifest.BundleSHA256, ledger)
		fetched <- fetchResult{prepared: prepared, err: err}
	}()
	deleted := make(chan error, 1)
	go func() {
		deleted <- store.RemoveVerified(context.Background(), key, manifest.BundleSHA256)
	}()
	select {
	case <-fetched:
		t.Fatal("fetch crossed the held object lock")
	case <-deleted:
		t.Fatal("delete crossed the held object lock")
	case <-time.After(20 * time.Millisecond):
	}
	release()
	fetch := <-fetched
	deleteErr := <-deleted
	if deleteErr != nil {
		t.Fatalf("verified delete failed: %v", deleteErr)
	}
	if fetch.err == nil {
		defer fetch.prepared.Cleanup()
		for relative, expected := range want {
			got, err := os.ReadFile(filepath.Join(fetch.prepared.Path, relative))
			if err != nil || string(got) != string(expected) {
				t.Fatalf("serialized fetch returned incomplete %s: %v", relative, err)
			}
		}
	} else if !errors.Is(fetch.err, os.ErrNotExist) {
		t.Fatalf("fetch/delete race returned unexpected error: %v", fetch.err)
	}
	if _, err := store.Verify(context.Background(), key, manifest.BundleSHA256); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("object remains after serialized delete: %v", err)
	}
}

func TestVerifyRejectsTamperedAndUnexpectedObjectFiles(t *testing.T) {
	source, key, _ := fixture(t)
	store, err := New(filepath.Join(t.TempDir(), "tier2"))
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := store.Put(context.Background(), source, key)
	if err != nil {
		t.Fatal(err)
	}
	object := objectPath(store.root, key)
	if err := os.WriteFile(filepath.Join(object, "region", "extra.mcc"), []byte("unexpected"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Verify(context.Background(), key, manifest.BundleSHA256); err == nil {
		t.Fatal("unexpected object member was accepted")
	}
	if err := os.Remove(filepath.Join(object, "region", "extra.mcc")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(object, "region", "c.-1.-32.mcc"), []byte("tampered"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Verify(context.Background(), key, manifest.BundleSHA256); err == nil {
		t.Fatal("tampered object member was accepted")
	}
}

func TestMissingManifestIsNotAnAbsentObject(t *testing.T) {
	source, key, _ := fixture(t)
	store, err := New(filepath.Join(t.TempDir(), "tier2"))
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := store.Put(context.Background(), source, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(objectPath(store.root, key), "manifest.json")); err != nil {
		t.Fatal(err)
	}
	for _, err := range []error{
		func() error { _, err := store.Verify(context.Background(), key, manifest.BundleSHA256); return err }(),
		store.RemoveVerified(context.Background(), key, manifest.BundleSHA256),
	} {
		if !errors.Is(err, os.ErrNotExist) || errors.Is(err, ErrObjectAbsent) {
			t.Fatalf("missing manifest error = %v", err)
		}
	}
}

func TestRemoveVerifiedRequiresMatchingTrustedManifest(t *testing.T) {
	source, key, _ := fixture(t)
	store, err := New(filepath.Join(t.TempDir(), "tier2"))
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := store.Put(context.Background(), source, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.RemoveVerified(context.Background(), key, strings.Repeat("f", 64)); err == nil {
		t.Fatal("object was deleted with a mismatched trusted hash")
	}
	if _, err := store.Verify(context.Background(), key, manifest.BundleSHA256); err != nil {
		t.Fatalf("mismatched delete damaged object: %v", err)
	}
	if err := store.RemoveVerified(context.Background(), key, manifest.BundleSHA256); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Verify(context.Background(), key, manifest.BundleSHA256); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("deleted object verify error = %v, want not-exist", err)
	}
}

func TestInvalidDimensionCannotEscapeObjectRoot(t *testing.T) {
	store, err := New(filepath.Join(t.TempDir(), "tier2"))
	if err != nil {
		t.Fatal(err)
	}
	key := index.Key{Dimension: "../outside", RegionX: 0, RegionZ: 0}
	if _, err := store.Verify(context.Background(), key, ""); err == nil || errors.Is(err, os.ErrNotExist) {
		t.Fatalf("invalid dimension verification error = %v", err)
	}
	if _, err := store.Fetch(context.Background(), key, t.TempDir(), "", testLedger(t, 1)); err == nil || errors.Is(err, os.ErrNotExist) {
		t.Fatalf("invalid dimension fetch error = %v", err)
	}
}

func testLedger(t *testing.T, reserve uint64) *localspace.Ledger {
	t.Helper()
	ledger, err := localspace.Open(filepath.Join(testutil.PrivateDir(t), "ledger.db"), reserve)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ledger.Close() })
	return ledger
}
