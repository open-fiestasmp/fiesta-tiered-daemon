//go:build linux

package transfer

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/localspace"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/testutil"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/tierexport"
)

func TestOfflineSnapshotPaperRestore(t *testing.T) {
	jar, plugin := os.Getenv("FIESTA_TEST_PAPER_JAR"), os.Getenv("FIESTA_TEST_COLD_PLUGIN")
	if os.Getenv("FIESTA_TEST_SNAPSHOT_PAPER") != "1" {
		t.Skip("requires an isolated Paper bundler and test plugin")
	}
	if !filepath.IsAbs(jar) || !filepath.IsAbs(plugin) {
		t.Fatal("absolute Paper bundler and test plugin paths are required")
	}
	base := testutil.PrivateDir(t)
	source, restore := filepath.Join(base, "source"), filepath.Join(base, "restore")
	for _, dir := range []string{source, restore} {
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	properties := []byte("server-ip=127.0.0.1\nserver-port=0\nonline-mode=false\nlevel-name=world\nview-distance=3\nsimulation-distance=3\nenable-query=false\nenable-rcon=false\n")
	for _, dir := range []string{source, restore} {
		for name, data := range map[string][]byte{"eula.txt": []byte("eula=true\n"), "server.properties": properties} {
			if err := os.WriteFile(filepath.Join(dir, name), data, 0600); err != nil {
				t.Fatal(err)
			}
		}
	}
	const chunk = int64(320)
	seedDisposableWorldMode(t, jar, source, plugin, base, chunk, chunk, "seed-rich", "SEEDED_FULL_DATA:")
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	backing, visible := map[string]string{}, map[string]string{}
	names := map[string]string{"overworld": "world", "nether": "world_nether", "end": "world_the_end"}
	for dim, name := range names {
		world := filepath.Join(source, name)
		visible[dim] = world
		if dim == "nether" {
			visible[dim] = filepath.Join(world, "DIM-1")
		} else if dim == "end" {
			visible[dim] = filepath.Join(world, "DIM1")
		}
		backing[dim] = filepath.Join(base, "backing-"+dim)
		if err := os.Mkdir(backing[dim], 0700); err != nil {
			t.Fatal(err)
		}
		for _, component := range []string{"region", "entities", "poi"} {
			original := filepath.Join(visible[dim], component)
			if _, err := os.Stat(original); os.IsNotExist(err) {
				if err := os.MkdirAll(original, 0700); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.Rename(original, filepath.Join(backing[dim], component)); err != nil {
				t.Fatal(err)
			}
			if err := os.Mkdir(original, 0700); err != nil {
				t.Fatal(err)
			}
		}
	}
	key := index.Key{Dimension: "overworld", RegionX: chunk >> 5, RegionZ: chunk >> 5}
	files, err := bundle.ScanRegion(ctx, backing[key.Dimension], key)
	if err != nil {
		t.Fatal(err)
	}
	store, err := objectstore.New(filepath.Join(base, "remote"))
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := store.Put(ctx, backing[key.Dimension], key)
	if err != nil {
		t.Fatal(err)
	}
	db, err := index.Open(filepath.Join(base, "index.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	now := time.Now().UTC()
	for _, err := range []error{
		db.InsertLocalBundle(key, files, now),
		db.ConfigureQuota(index.USA, index.Tier2HardLimit, index.Tier2HighWater, 0),
		db.ReconcileExternalUsage(index.USA, 0, now),
		db.BeginMove(key, index.USA, now),
		db.TryReserve(index.USA, "snapshot-test", manifest.RawBytes, false, now),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := db.ReadyMove(key, index.USA, manifest.RawBytes, manifest.BundleSHA256, manifest.BundleSHA256, "snapshot-test"); err != nil {
		t.Fatal(err)
	}
	if err := db.CommitMove(key, index.USA, now); err != nil {
		t.Fatal(err)
	}
	for _, file := range files {
		if err := os.Remove(filepath.Join(backing[key.Dimension], file.Component, file.Filename)); err != nil {
			t.Fatal(err)
		}
	}
	plan, err := tierexport.Plan(ctx, db, backing)
	if err != nil || len(plan) != 1 {
		t.Fatalf("snapshot plan: %v", err)
	}
	output, stage := testutil.PrivateDir(t), testutil.PrivateDir(t)
	ledger, err := localspace.Open(filepath.Join(base, "space.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer ledger.Close()
	var archive bytes.Buffer
	if err := tierexport.Stream(ctx, plan, store, ledger, stage, backing, visible, &archive); err != nil {
		t.Fatal(err)
	}
	if err := tierexport.VerifyStream(ctx, bytes.NewReader(archive.Bytes())); err != nil {
		t.Fatalf("streamed Paper snapshot: %v", err)
	}
	if err := extractTestSnapshot(bytes.NewReader(archive.Bytes()), output); err != nil {
		t.Fatal(err)
	}
	if err := tierexport.VerifySnapshot(ctx, output); err != nil {
		t.Fatal(err)
	}
	for dim, name := range names {
		if err := os.Rename(filepath.Join(output, dim), filepath.Join(restore, name)); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Mkdir(filepath.Join(restore, "plugins"), 0700); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(plugin)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(restore, "plugins", "FiestaTierE2E.jar"), data, 0600); err != nil {
		t.Fatal(err)
	}
	restoreCtx, stop := context.WithTimeout(context.Background(), 150*time.Second)
	defer stop()
	result := filepath.Join(base, "result")
	cmd := exec.CommandContext(restoreCtx, "java", "-XX:ActiveProcessorCount=2", "-Xms512M", "-Xmx1G",
		"-Dfiesta.test.mode=verify-rich", fmt.Sprintf("-Dfiesta.test.chunkX=%d", chunk),
		fmt.Sprintf("-Dfiesta.test.chunkZ=%d", chunk), "-Dfiesta.test.keepAliveSeconds=0",
		"-Dfiesta.test.result="+result, "-jar", jar, "nogui")
	cmd.Dir = restore
	log, err := os.Create(filepath.Join(base, "restore.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	cmd.Stdout, cmd.Stderr = log, log
	if err := cmd.Run(); err != nil {
		t.Fatal("disposable restored Paper failed:", err)
	}
	receipt, err := os.ReadFile(result)
	if err != nil || !strings.Contains(string(receipt), "FULL_DATA_RESTORED:") {
		t.Fatalf("restored Paper did not verify the saved data: %s, %v", receipt, err)
	}
	t.Log("restored Paper verified blocks, entities, POI and oversized chunk data from the remote-only region")
}

func extractTestSnapshot(input io.Reader, output string) error {
	reader := tar.NewReader(input)
	for {
		header, err := reader.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		name := strings.TrimSuffix(header.Name, "/")
		if !filepath.IsLocal(name) || filepath.Clean(name) != name {
			return errors.New("invalid test archive path")
		}
		path := filepath.Join(output, name)
		if header.Typeflag == tar.TypeDir {
			if err := os.MkdirAll(path, 0700); err != nil {
				return err
			}
			continue
		}
		if header.Typeflag != tar.TypeReg {
			return errors.New("unexpected test archive entry")
		}
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			return err
		}
		file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, os.FileMode(header.Mode))
		if err != nil {
			return err
		}
		_, copyErr := io.Copy(file, reader)
		if err := errors.Join(copyErr, file.Chmod(os.FileMode(header.Mode)), file.Close()); err != nil {
			return err
		}
		if err := os.Chtimes(path, header.ModTime, header.ModTime); err != nil {
			return err
		}
	}
}
