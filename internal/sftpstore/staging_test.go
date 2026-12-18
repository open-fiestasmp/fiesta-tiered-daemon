package sftpstore

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
)

type interruptedRemote struct{ remoteFS }

func (r interruptedRemote) Create(name string) (remoteFile, error) {
	f, err := r.remoteFS.Create(name)
	if err != nil || path.Base(name) == "manifest.json" {
		return f, err
	}
	return interruptedFile{f}, nil
}

type interruptedFile struct{ remoteFile }

func (f interruptedFile) Write(data []byte) (int, error) {
	n := len(data) / 2
	written, err := f.remoteFile.Write(data[:n])
	if err != nil {
		return written, err
	}
	return written, errors.New("interrupted transfer")
}

func interruptedStage(t *testing.T) (*Store, *localRemote, string, objectstore.UploadStage) {
	t.Helper()
	source, key, _ := fixture(t)
	remote := &localRemote{root: t.TempDir()}
	if err := os.Mkdir(remote.local("/tier2"), 0700); err != nil {
		t.Fatal(err)
	}
	fail := true
	store := newStore("/tier2", func(context.Context) (remoteFS, error) {
		if fail {
			return interruptedRemote{remote}, nil
		}
		return remote, nil
	})
	if _, err := store.Put(context.Background(), source, key); err == nil {
		t.Fatal("interrupted upload succeeded")
	}
	fail = false
	stages, err := store.UploadStages(context.Background())
	if err != nil || len(stages) != 1 || stages[0].Empty || stages[0].Key != key {
		t.Fatalf("stages = %+v, %v", stages, err)
	}
	return store, remote, source, stages[0]
}

func TestRecoverInterruptedUploadStage(t *testing.T) {
	store, _, source, stage := interruptedStage(t)
	ctx := context.Background()
	if err := store.DiscardUploadStage(ctx, stage, source); err != nil {
		t.Fatal(err)
	}
	if err := store.CheckStaging(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Put(ctx, source, stage.Key); err != nil {
		t.Fatalf("retry after recovery: %v", err)
	}
}

func TestUploadStageRejectsChangedOrUnknownData(t *testing.T) {
	for _, change := range []string{"member", "unknown", "symlink", "source", "manifest"} {
		t.Run(change, func(t *testing.T) {
			store, remote, source, stage := interruptedStage(t)
			stageRoot := remote.local(path.Join("/tier2/.staging", stage.Name))
			children, err := os.ReadDir(stageRoot)
			if err != nil {
				t.Fatal(err)
			}
			var member string
			for _, child := range children {
				if child.IsDir() {
					files, err := os.ReadDir(filepath.Join(stageRoot, child.Name()))
					if err != nil {
						t.Fatalf("stage files: %v", err)
					}
					if len(files) == 0 {
						continue
					}
					member = filepath.Join(stageRoot, child.Name(), files[0].Name())
				}
			}
			if member == "" {
				t.Fatal("missing interrupted member")
			}
			switch change {
			case "member":
				if err := os.WriteFile(member, []byte("different"), 0600); err != nil {
					t.Fatal(err)
				}
			case "unknown":
				if err := os.WriteFile(filepath.Join(stageRoot, "extra"), []byte("keep"), 0600); err != nil {
					t.Fatal(err)
				}
			case "symlink":
				if err := os.Remove(member); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(filepath.Join(source, "region", "r.-1.-1.mca"), member); err != nil {
					t.Fatal(err)
				}
			case "source":
				if err := os.WriteFile(filepath.Join(source, "entities", "r.-1.-1.mca"), bytes.Repeat([]byte{1}, 8192), 0600); err != nil {
					t.Fatal(err)
				}
			case "manifest":
				if err := os.WriteFile(filepath.Join(stageRoot, "manifest.json"), []byte("{}"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			if err := store.DiscardUploadStage(context.Background(), stage, source); err == nil {
				t.Fatal("unsafe stage removed")
			}
			if _, err := os.Lstat(stageRoot); err != nil {
				t.Fatalf("stage lost: %v", err)
			}
			if _, err := os.Lstat(member); err != nil {
				t.Fatalf("member lost: %v", err)
			}
		})
	}
}

func TestUploadStageLostRemovalAcknowledgement(t *testing.T) {
	store, remote, source, stage := interruptedStage(t)
	stageRoot := remote.local(path.Join("/tier2/.staging", stage.Name))
	remote.loseRemoveAckOn = ""
	entries, err := os.ReadDir(stageRoot)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.IsDir() {
			files, err := os.ReadDir(filepath.Join(stageRoot, entry.Name()))
			if err != nil {
				t.Fatalf("members: %v", err)
			}
			if len(files) == 0 {
				continue
			}
			remote.loseRemoveAckOn = path.Join("/tier2/.staging", stage.Name, entry.Name(), files[0].Name())
		}
	}
	if remote.loseRemoveAckOn == "" {
		t.Fatal("missing interrupted member")
	}
	if err := store.DiscardUploadStage(context.Background(), stage, source); err == nil {
		t.Fatal("expected lost acknowledgement")
	}
	if err := store.DiscardUploadStage(context.Background(), stage, source); err != nil {
		t.Fatalf("retry after lost acknowledgement: %v", err)
	}
	if err := store.CheckStaging(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestEmptyAndUnidentifiedUploadStages(t *testing.T) {
	remote := &localRemote{root: t.TempDir()}
	dir := remote.local("/tier2/.staging")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	store := newStore("/tier2", func(context.Context) (remoteFS, error) { return remote, nil })
	name := strings.Repeat("a", 32)
	if err := os.Mkdir(filepath.Join(dir, name), 0700); err != nil {
		t.Fatal(err)
	}
	stages, err := store.UploadStages(context.Background())
	if err != nil || len(stages) != 1 || !stages[0].Empty {
		t.Fatalf("stages = %+v, %v", stages, err)
	}
	if err := store.DiscardUploadStage(context.Background(), stages[0], ""); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, name), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name, "partial"), []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := store.UploadStages(context.Background()); err == nil {
		t.Fatal("unidentified stage accepted")
	}
}
