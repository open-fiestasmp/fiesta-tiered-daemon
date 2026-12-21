package sftpstore

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
)

func runBundleReader(root string, key index.Key) ([]byte, error) {
	command := exec.Command("python3", "-c", bundleReader, root, key.Dimension,
		fmt.Sprint(key.RegionX), fmt.Sprint(key.RegionZ))
	return command.Output()
}

type testBundleStream struct {
	io.Reader
	waitErr error
	closed  bool
}

func (s *testBundleStream) Close()      { s.closed = true }
func (s *testBundleStream) Wait() error { return s.waitErr }

func TestFetchStreamChecksExitAndCleansStage(t *testing.T) {
	source, key, _ := fixture(t)
	remote := &localRemote{root: t.TempDir()}
	if err := os.Mkdir(remote.local("/tier2"), 0700); err != nil {
		t.Fatal(err)
	}
	store := newStore("/tier2", func(context.Context) (remoteFS, error) { return remote, nil })
	manifest, err := store.Put(context.Background(), source, key)
	if err != nil {
		t.Fatal(err)
	}
	data, err := runBundleReader(remote.local("/tier2"), key)
	if err != nil {
		t.Fatal(err)
	}
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprint(fail), func(t *testing.T) {
			stream := &testBundleStream{Reader: bytes.NewReader(data)}
			if fail {
				stream.waitErr = errors.New("remote process failed")
			}
			store.stream = func(context.Context, index.Key) (readBundle, error) { return stream, nil }
			staging := t.TempDir()
			prepared, err := store.Fetch(context.Background(), key, staging, manifest.BundleSHA256, testLedger(t, 1))
			if !stream.closed || (err != nil) != fail {
				t.Fatalf("closed=%t error=%v", stream.closed, err)
			}
			if !fail {
				if err := prepared.Cleanup(); err != nil {
					t.Fatal(err)
				}
			}
			if entries, err := os.ReadDir(staging); err != nil || len(entries) != 0 {
				t.Fatalf("staging not empty: %v, %v", entries, err)
			}
		})
	}
}

func TestBundleReaderRoundTrip(t *testing.T) {
	source, key, files := fixture(t)
	remote := &localRemote{root: t.TempDir()}
	if err := os.Mkdir(remote.local("/tier2"), 0700); err != nil {
		t.Fatal(err)
	}
	store := newStore("/tier2", func(context.Context) (remoteFS, error) { return remote, nil })
	manifest, err := store.Put(context.Background(), source, key)
	if err != nil {
		t.Fatal(err)
	}
	data, err := runBundleReader(remote.local("/tier2"), key)
	if err != nil {
		t.Fatal(err)
	}
	reader := bytes.NewReader(data)
	got, err := readStreamManifest(reader, key)
	if err != nil || got.BundleSHA256 != manifest.BundleSHA256 {
		t.Fatalf("manifest = %v, error = %v", got.BundleSHA256, err)
	}
	destination := t.TempDir()
	if err := downloadStream(context.Background(), reader, destination, got.Files); err != nil {
		t.Fatal(err)
	}
	for name, want := range files {
		actual, err := os.ReadFile(filepath.Join(destination, name))
		if err != nil || !bytes.Equal(actual, want) {
			t.Fatalf("member %s differs: %v", name, err)
		}
	}
}

func TestBundleReaderRejectsUnsafeRemoteEntries(t *testing.T) {
	for _, scenario := range []string{"root symlink", "component symlink", "member symlink", "extra member", "invalid manifest"} {
		t.Run(scenario, func(t *testing.T) {
			source, key, _ := fixture(t)
			remote := &localRemote{root: t.TempDir()}
			root := remote.local("/tier2")
			if err := os.Mkdir(root, 0700); err != nil {
				t.Fatal(err)
			}
			store := newStore("/tier2", func(context.Context) (remoteFS, error) { return remote, nil })
			if _, err := store.Put(context.Background(), source, key); err != nil {
				t.Fatal(err)
			}
			bundle := remote.local(store.objectPath(key))
			switch scenario {
			case "root symlink":
				if err := os.Rename(root, root+".real"); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(root+".real", root); err != nil {
					t.Fatal(err)
				}
			case "member symlink":
				name := filepath.Join(bundle, "region", "r.-1.-1.mca")
				target := filepath.Join(remote.root, "outside")
				if err := os.Rename(name, target); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(target, name); err != nil {
					t.Fatal(err)
				}
			case "component symlink":
				name := filepath.Join(bundle, "region")
				target := filepath.Join(remote.root, "outside")
				if err := os.Rename(name, target); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(target, name); err != nil {
					t.Fatal(err)
				}
			case "extra member":
				if err := os.WriteFile(filepath.Join(bundle, "poi", "extra"), []byte("extra"), 0600); err != nil {
					t.Fatal(err)
				}
			case "invalid manifest":
				if err := os.WriteFile(filepath.Join(bundle, "manifest.json"), []byte("{}"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := runBundleReader(root, key); err == nil {
				t.Fatal("unsafe bundle was accepted")
			}
		})
	}
}

func TestStreamRejectsInvalidOrCorruptData(t *testing.T) {
	key := index.Key{Dimension: "overworld", RegionX: -1, RegionZ: -1}
	for _, data := range [][]byte{nil, {0, 0, 0, 0}, {0, 64, 0, 1}, {0, 0, 0, 2, '{'}} {
		if _, err := readStreamManifest(bytes.NewReader(data), key); err == nil {
			t.Fatal("accepted invalid header")
		}
	}
	source, key, _ := fixture(t)
	remote := &localRemote{root: t.TempDir()}
	if err := os.Mkdir(remote.local("/tier2"), 0700); err != nil {
		t.Fatal(err)
	}
	store := newStore("/tier2", func(context.Context) (remoteFS, error) { return remote, nil })
	if _, err := store.Put(context.Background(), source, key); err != nil {
		t.Fatal(err)
	}
	data, err := runBundleReader(remote.local("/tier2"), key)
	if err != nil {
		t.Fatal(err)
	}
	headerSize := binary.BigEndian.Uint32(data[:4])
	manifest, err := readStreamManifest(bytes.NewReader(data), key)
	if err != nil {
		t.Fatal(err)
	}
	payload := data[4+headerSize:]
	for _, broken := range [][]byte{payload[:len(payload)-1], append(bytes.Clone(payload), 1), append([]byte{payload[0] ^ 1}, payload[1:]...)} {
		if err := downloadStream(context.Background(), bytes.NewReader(broken), t.TempDir(), manifest.Files); err == nil {
			t.Fatal("accepted invalid payload")
		}
	}
	var invalid objectstore.Manifest
	if err := json.Unmarshal(data[4:4+headerSize], &invalid); err != nil {
		t.Fatal(err)
	}
	invalid.Dimension = "end"
	encoded, err := json.Marshal(invalid)
	if err != nil {
		t.Fatal(err)
	}
	var framed bytes.Buffer
	_ = binary.Write(&framed, binary.BigEndian, uint32(len(encoded)))
	_, _ = framed.Write(encoded)
	if _, err := readStreamManifest(&framed, key); err == nil {
		t.Fatal("accepted a different bundle")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := downloadStream(ctx, strings.NewReader(""), t.TempDir(), manifest.Files); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation = %v", err)
	}
}
